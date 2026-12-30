package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The first omp whose auth gateway takes `--clients`.
var gatewayMinOmp = [3]int{18, 11, 2}

var ompVersionPattern = regexp.MustCompile(`(\d+)\.(\d+)\.(\d+)`)

var errGatewayExited = errors.New("exited")

var errGatewayClosed = errors.New("the model gateway is shut down")

// modelGateway runs `omp auth-broker serve` and `omp auth-gateway serve` for jobs
// on hosts without a model login, and owns the gateway's client list.
const maxPinnedExits = 3

type modelGateway struct {
	dir           string
	locate        func() (string, error)
	defaultBroker string
	idle          time.Duration
	startWait     time.Duration
	acceptWait    time.Duration
	note          func(string)
	// moved is told each job whose lease names a port the gateway gave up.
	moved func(jobID string)
	// orphans is set where a killed hub leaves its servers running; Prune then
	// stops the ones this hub's predecessor recorded.
	orphans    bool
	stopOrphan func(pid int)
	http       *http.Client
	closing    chan struct{}

	// procMu serialises starting and stopping the servers and guards the fields
	// up to mu. It is taken before mu, never while holding it.
	procMu        sync.Mutex
	broker        *gatewayProc
	gateway       *gatewayProc
	brokerPort    int
	pinnedExits   int
	gatewayPort   int
	gatewayBroker string
	brokerToken   string
	brokerHint    string
	previous      map[string]gatewayServer

	mu        sync.Mutex
	clients   map[string]*gatewayClient
	pending   int
	idleTimer *time.Timer
	idleGen   uint64
	closed    bool
}

type gatewayServer struct {
	PID  int `json:"pid"`
	Port int `json:"port"`
}

// gatewayClient is one entry of the clients file; omp refuses unknown fields.
type gatewayClient struct {
	TokenSHA256 string   `json:"tokenSha256"`
	Models      []string `json:"models"`

	leased  bool
	dropped bool // released or never granted: not to be restored
	port    int  // the one the lease names
	moved   bool // revoked because the gateway gave that port up
}

type gatewayLease struct {
	// Addr is the gateway's loopback host:port. It stays the same when the
	// gateway is restarted while the lease is held.
	Addr  string
	Token string

	gateway *modelGateway
	jobID   string
	client  *gatewayClient
}

// Release revokes the token; the gateway notices within 10 s. It does nothing
// once a later Acquire for the same job has replaced this lease.
func (l *gatewayLease) Release() {
	m := l.gateway
	m.mu.Lock()
	defer m.mu.Unlock()
	l.client.dropped = true
	if m.clients[l.jobID] != l.client {
		return
	}
	delete(m.clients, l.jobID)
	m.saveLocked()
	m.armIdleLocked()
}

// movedAway reports a lease that was revoked because the gateway had to take another port.
func (l *gatewayLease) movedAway() bool {
	l.gateway.mu.Lock()
	defer l.gateway.mu.Unlock()
	return l.client.moved
}

type gatewayProc struct {
	name     string
	cmd      *exec.Cmd
	output   *tailBuffer
	done     chan struct{}
	stopping atomic.Bool
}

func (p *gatewayProc) alive() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// newModelGateway reads the client list an earlier hub left in dir. Those jobs'
// tokens are not recoverable: call Prune, and Acquire again for each job that
// reconnects.
func newModelGateway(dir string) *modelGateway {
	m := &modelGateway{
		dir:           dir,
		locate:        locateOmpBinary,
		defaultBroker: ompDefaultBrokerURL,
		idle:          5 * time.Minute,
		startWait:     time.Minute,
		acceptWait:    30 * time.Second,
		note:          func(string) {},
		orphans:       gatewayLeavesOrphans,
		stopOrphan:    stopGatewayOrphan,
		http:          &http.Client{Timeout: 5 * time.Second},
		closing:       make(chan struct{}),
		clients:       map[string]*gatewayClient{},
		moved: func(jobID string) {
			if store := globalStore; store != nil {
				goSync(func() { store.gatewayMoved(jobID) })
			}
		},
	}
	if data, err := os.ReadFile(m.serversPath()); err == nil {
		_ = json.Unmarshal(data, &m.previous)
	}
	data, err := os.ReadFile(m.clientsPath())
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("Warning: model gateway clients not read: %v", err)
		}
		return m
	}
	var saved map[string]*gatewayClient
	if err := json.Unmarshal(data, &saved); err != nil {
		log.Printf("Warning: model gateway clients file %s is not valid, starting with no clients", m.clientsPath())
		return m
	}
	for jobID, c := range saved {
		// One bad entry would make the gateway refuse every client.
		if c == nil || !hubIDPattern.MatchString(jobID) || checkGatewayModels(c.Models) != nil {
			continue
		}
		if sum, err := hex.DecodeString(c.TokenSHA256); err != nil || len(sum) != sha256.Size {
			continue
		}
		m.clients[jobID] = c
	}
	return m
}

func (m *modelGateway) clientsPath() string { return filepath.Join(m.dir, "gateway-clients.json") }

func (m *modelGateway) serversPath() string { return filepath.Join(m.dir, "gateway-servers.json") }

func checkGatewayModels(models []string) error {
	if len(models) == 0 {
		return errors.New("model gateway: no models named; list each model the job may call as provider/id")
	}
	for _, model := range models {
		provider, id, ok := strings.Cut(model, "/")
		if !ok || provider == "" || id == "" || strings.Contains(model, "*") ||
			strings.TrimSpace(provider) != provider || strings.TrimSpace(id) != id {
			return fmt.Errorf("model gateway: model %q is not provider/id", model)
		}
	}
	return nil
}

func newGatewayToken() (token, hash string, err error) {
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", "", err
	}
	token = base64.RawURLEncoding.EncodeToString(random[:])
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}

// Acquire gives jobID a fresh token for models and returns once the gateway
// accepts it. It replaces any entry the job already has, which is how a job that
// reconnects after a hub restart gets a new token; the old token stops working.
func (m *modelGateway) Acquire(ctx context.Context, jobID string, models []string) (lease *gatewayLease, err error) {
	if !hubIDPattern.MatchString(jobID) {
		return nil, fmt.Errorf("model gateway: invalid job id %q", jobID)
	}
	if err := checkGatewayModels(models); err != nil {
		return nil, err
	}
	token, hash, err := newGatewayToken()
	if err != nil {
		return nil, err
	}
	client := &gatewayClient{TokenSHA256: hash, Models: append([]string(nil), models...)}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errGatewayClosed
	}
	previous := m.clients[jobID]
	m.clients[jobID] = client
	if err := m.saveLocked(); err != nil {
		m.restoreLocked(jobID, client, previous)
		m.mu.Unlock()
		return nil, fmt.Errorf("model gateway: write %s: %w", m.clientsPath(), err)
	}
	m.pending++
	m.armIdleLocked()
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.pending--
		if err != nil {
			client.dropped = true
			if m.clients[jobID] == client {
				m.restoreLocked(jobID, client, previous)
				m.saveLocked()
			}
		} else {
			client.leased = true
		}
		m.armIdleLocked()
	}()

	m.procMu.Lock()
	port, err := m.ensure(ctx)
	if err == nil {
		m.mu.Lock()
		client.port = port
		m.mu.Unlock()
	}
	m.procMu.Unlock()
	if err != nil {
		return nil, err
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if err := m.awaitToken(ctx, addr, token, jobID, client); err != nil {
		return nil, err
	}
	return &gatewayLease{Addr: addr, Token: token, gateway: m, jobID: jobID, client: client}, nil
}

// Prune drops the entries of jobs that are over. live must not call back into
// the gateway. After a killed hub, where orphans is set, it also stops the
// servers left behind, which can take as long as one re-read of the clients file.
func (m *modelGateway) Prune(live func(jobID string) bool) {
	m.dropEntries(live)
	m.stopOrphans(context.Background())
}

func (m *modelGateway) dropEntries(live func(jobID string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	for jobID := range m.clients {
		if !live(jobID) {
			delete(m.clients, jobID)
			changed = true
		}
	}
	if changed {
		m.saveLocked()
		m.armIdleLocked()
	}
}

// stopOrphans signals a recorded server only after its port has proved to be
// that server: a recorded pid alone may belong to anything by now.
func (m *modelGateway) stopOrphans(ctx context.Context) {
	m.procMu.Lock()
	defer m.procMu.Unlock()
	previous := m.previous
	m.previous = nil
	if !m.orphans {
		return
	}
	if s := previous["auth-gateway"]; s.PID > 0 && (m.gateway == nil || s.Port != m.gatewayPort) && m.readsOurClients(ctx, s.Port) {
		m.stopOrphan(s.PID)
	}
	if s := previous["auth-broker"]; s.PID > 0 && (m.broker == nil || s.Port != m.brokerPort) && m.takesOurBrokerToken(ctx, s.Port) {
		m.stopOrphan(s.PID)
	}
}

// readsOurClients proves the gateway on port serves this clients file, with a
// client that may use no model and whose token is never saved.
func (m *modelGateway) readsOurClients(ctx context.Context, port int) bool {
	url := "http://127.0.0.1:" + strconv.Itoa(port)
	if !m.answers(ctx, url+"/healthz", "") {
		return false
	}
	token, hash, err := newGatewayToken()
	if err != nil {
		return false
	}
	const probe = "hub_orphan_probe"
	m.mu.Lock()
	m.clients[probe] = &gatewayClient{TokenSHA256: hash, Models: []string{}, dropped: true}
	err = m.saveLocked()
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.clients, probe)
		m.saveLocked()
	}()
	if err != nil {
		return false
	}
	timeout := time.NewTimer(m.acceptWait)
	defer timeout.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !m.answers(ctx, url+"/v1/models", token) {
		select {
		case <-ctx.Done():
			return false
		case <-m.closing:
			return false
		case <-timeout.C:
			return false
		case <-tick.C:
		}
	}
	return true
}

func (m *modelGateway) takesOurBrokerToken(ctx context.Context, port int) bool {
	url := "http://127.0.0.1:" + strconv.Itoa(port)
	if !m.answers(ctx, url+"/v1/healthz", "") {
		return false
	}
	bin, err := m.checkOmp(ctx)
	if err != nil {
		return false
	}
	token, err := m.run(ctx, bin, "auth-broker", "token")
	return err == nil && m.answers(ctx, url+"/v1/snapshot", token)
}

func stopGatewayOrphan(pid int) {
	// Windows has no polite stop for a process without a console.
	if runtime.GOOS == "windows" {
		killProcessGroup(pid)
		return
	}
	terminateProcessGroup(pid)
}

// Close stops both servers. The client list stays for the next hub.
func (m *modelGateway) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	close(m.closing)
	m.armIdleLocked()
	m.mu.Unlock()
	m.procMu.Lock()
	defer m.procMu.Unlock()
	m.stopServers()
}

// Revoke drops jobID's entry, whichever Acquire made it, also one an earlier hub made.
func (m *modelGateway) Revoke(jobID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	client := m.clients[jobID]
	if client == nil {
		return
	}
	client.dropped = true
	delete(m.clients, jobID)
	m.saveLocked()
	m.armIdleLocked()
}

func (m *modelGateway) restoreLocked(jobID string, current, previous *gatewayClient) {
	if m.clients[jobID] != current {
		return
	}
	if previous == nil || previous.dropped {
		delete(m.clients, jobID)
	} else {
		m.clients[jobID] = previous
	}
}

// saveLocked replaces the clients file whole: the gateway refuses every client
// while it cannot parse it.
func (m *modelGateway) saveLocked() (err error) {
	defer func() {
		if err != nil {
			log.Printf("Warning: model gateway clients not saved: %v", err)
		}
	}()
	return writeGatewayFile(m.clientsPath(), m.clients)
}

func (m *modelGateway) recordServers() {
	if !m.orphans {
		return
	}
	servers := map[string]gatewayServer{}
	if m.broker != nil {
		servers[m.broker.name] = gatewayServer{PID: m.broker.cmd.Process.Pid, Port: m.brokerPort}
	}
	if m.gateway != nil {
		servers[m.gateway.name] = gatewayServer{PID: m.gateway.cmd.Process.Pid, Port: m.gatewayPort}
	}
	if err := writeGatewayFile(m.serversPath(), servers); err != nil {
		log.Printf("Warning: model gateway servers not recorded: %v", err)
	}
}

// writeGatewayFile replaces path whole, readable by the hub's user only.
func writeGatewayFile(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "gateway-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err := errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	// Windows refuses the rename while the gateway has the file open.
	for attempt := 0; ; attempt++ {
		if err = os.Rename(tmp.Name(), path); err == nil || attempt == 20 {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (m *modelGateway) leasedLocked() bool {
	for _, c := range m.clients {
		if c.leased {
			return true
		}
	}
	return false
}

func (m *modelGateway) leased() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.leasedLocked()
}

func (m *modelGateway) inUse() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closed && (m.pending > 0 || m.leasedLocked())
}

func (m *modelGateway) armIdleLocked() {
	m.idleGen++
	if m.idleTimer != nil {
		m.idleTimer.Stop()
		m.idleTimer = nil
	}
	if m.closed || m.pending > 0 || m.leasedLocked() {
		return
	}
	gen := m.idleGen
	m.idleTimer = time.AfterFunc(m.idle, func() { m.stopIdle(gen) })
}

func (m *modelGateway) stopIdle(gen uint64) {
	m.procMu.Lock()
	defer m.procMu.Unlock()
	m.mu.Lock()
	current := gen == m.idleGen && !m.closed
	m.mu.Unlock()
	if current {
		m.stopServers()
		m.gatewayPort, m.brokerPort = 0, 0
	}
}

func (m *modelGateway) stopServers() {
	m.stop(m.gateway, 5*time.Second)
	// A stopping broker first saves a refresh the provider has already answered.
	m.stop(m.broker, 15*time.Second)
	m.gateway, m.broker = nil, nil
}

func (m *modelGateway) stop(p *gatewayProc, grace time.Duration) {
	if p == nil {
		return
	}
	p.stopping.Store(true)
	if p.alive() {
		terminateProcessGroup(p.cmd.Process.Pid)
		select {
		case <-p.done:
		case <-time.After(grace):
			killProcessGroup(p.cmd.Process.Pid)
			<-p.done
		}
	}
	m.note("stopped " + p.name)
}

// ensure starts whatever is not running and returns the gateway's port. The
// caller holds procMu.
func (m *modelGateway) ensure(ctx context.Context) (int, error) {
	select {
	case <-m.closing:
		return 0, errGatewayClosed
	default:
	}
	if m.gateway != nil && !m.gateway.alive() {
		m.gateway = nil
	}
	if m.broker != nil && !m.broker.alive() {
		m.broker = nil
	}
	bin := ""
	omp := func() (string, error) {
		if bin != "" {
			return bin, nil
		}
		var err error
		bin, err = m.checkOmp(ctx)
		return bin, err
	}
	brokerURL, env, err := m.ensureBroker(ctx, omp)
	if err != nil {
		return 0, err
	}
	if m.gateway != nil && m.gatewayBroker != brokerURL {
		m.stop(m.gateway, 5*time.Second)
		m.gateway = nil
	}
	if m.gateway != nil {
		return m.gatewayPort, nil
	}
	path, err := omp()
	if err != nil {
		return 0, err
	}
	// Held leases name the port, so the restarted gateway must take it again. A port that stays
	// taken is given up, or no job would get the gateway while one of them holds its lease.
	pinned := m.gatewayPort != 0 && m.leased() && m.pinnedExits < maxPinnedExits
	m.gateway, err = m.startServer(ctx, path, "auth-gateway", &m.gatewayPort, pinned, "/healthz", env,
		"--clients", m.clientsPath())
	if err != nil {
		if pinned && errors.Is(err, errGatewayExited) {
			m.pinnedExits++
		}
		return 0, fmt.Errorf("%w%s", err, m.brokerHint)
	}
	m.pinnedExits = 0
	m.gatewayBroker = brokerURL
	m.recordServers()
	m.revokeMoved(m.gatewayPort)
	return m.gatewayPort, nil
}

// revokeMoved revokes the leases that name another port than the gateway's: their jobs' forwards would
// hand requests, token included, to whatever took the old one.
func (m *modelGateway) revokeMoved(port int) {
	m.mu.Lock()
	var gone []string
	for jobID, client := range m.clients {
		if client.port != 0 && client.port != port {
			client.dropped, client.moved = true, true
			delete(m.clients, jobID)
			gone = append(gone, jobID)
		}
	}
	if len(gone) > 0 {
		m.saveLocked()
		m.armIdleLocked()
	}
	m.mu.Unlock()
	for _, jobID := range gone {
		m.moved(jobID)
	}
}

// userBroker is the broker the user's settings name, with what omp needs to be
// told about the settings only the hub reads. url is empty when only omp can
// resolve it.
func userBroker() (url string, env []string, ok bool, err error) {
	configured, _ := ompBrokerSettings()
	if v := strings.TrimSpace(os.Getenv("SUPERVISOR_AUTH_BROKER_URL")); v != "" {
		url = v
		env = append(env, "OMP_AUTH_BROKER_URL="+v)
	} else if v := strings.TrimSpace(os.Getenv("OMP_AUTH_BROKER_URL")); v != "" {
		url = v
	} else if configured != "" {
		if !strings.HasPrefix(configured, "!") {
			url = configured
		}
	} else {
		return "", nil, false, nil
	}
	if os.Getenv("SUPERVISOR_AUTH_BROKER_TOKEN") != "" || os.Getenv("SUPERVISOR_AUTH_BROKER_TOKEN_FILE") != "" {
		token, err := newBrokerSource("", nil).bearer()
		if err != nil {
			return "", nil, true, err
		}
		env = append(env, "OMP_AUTH_BROKER_TOKEN="+token)
	}
	return strings.TrimRight(url, "/"), env, true, nil
}

// ensureBroker returns the broker the gateway is to use: the configured one, one
// already answering on omp's default address, or else our own.
func (m *modelGateway) ensureBroker(ctx context.Context, omp func() (string, error)) (string, []string, error) {
	url, env, configured, err := userBroker()
	if err != nil {
		return "", nil, err
	}
	if configured {
		m.stop(m.broker, 15*time.Second)
		m.broker, m.brokerPort = nil, 0
		if url != "" && !m.answers(ctx, url+"/v1/healthz", "") {
			return "", nil, fmt.Errorf("the configured auth broker at %s does not answer: start it (`omp auth-broker serve`) or remove the setting that names it", url)
		}
		name := url
		if name == "" {
			name = "named by auth.broker.url"
		}
		m.brokerHint = fmt.Sprintf(" (configured auth broker %s; if it refused the token, fix %s)", name, brokerTokenSetting())
		// Only to keep it out of the gateway's output; omp may resolve it where the hub cannot.
		m.brokerToken, _ = newBrokerSource("", nil).bearer()
		return url, env, nil
	}
	own := func() (string, []string, error) {
		url := "http://127.0.0.1:" + strconv.Itoa(m.brokerPort)
		m.brokerHint = " (auth broker at " + url + ")"
		return url, []string{"OMP_AUTH_BROKER_URL=" + url, "OMP_AUTH_BROKER_TOKEN=" + m.brokerToken}, nil
	}
	if m.broker != nil {
		return own()
	}
	path, err := omp()
	if err != nil {
		return "", nil, err
	}
	// Prints the token in the broker's token file, creating the file as `serve` would.
	token, err := m.run(ctx, path, "auth-broker", "token")
	if err != nil {
		return "", nil, err
	}
	m.brokerToken = token
	if m.brokerPort == 0 && m.defaultBroker != "" && m.answers(ctx, m.defaultBroker+"/v1/healthz", "") &&
		m.answers(ctx, m.defaultBroker+"/v1/snapshot", token) {
		m.brokerHint = " (auth broker at " + m.defaultBroker + ")"
		return m.defaultBroker, []string{"OMP_AUTH_BROKER_URL=" + m.defaultBroker, "OMP_AUTH_BROKER_TOKEN=" + token}, nil
	}
	m.broker, err = m.startServer(ctx, path, "auth-broker", &m.brokerPort, false, "/v1/healthz", nil)
	if err != nil {
		return "", nil, err
	}
	m.recordServers()
	return own()
}

// brokerTokenSetting names where the configured broker's token comes from, in
// the order brokerSource.bearer and omp look for it.
func brokerTokenSetting() string {
	for _, env := range []string{"SUPERVISOR_AUTH_BROKER_TOKEN", "OMP_AUTH_BROKER_TOKEN", "SUPERVISOR_AUTH_BROKER_TOKEN_FILE"} {
		if os.Getenv(env) != "" {
			return env
		}
	}
	if _, token := ompBrokerSettings(); token != "" {
		return "auth.broker.token in the omp config"
	}
	return "~/.omp/auth-broker.token"
}

// startServer runs `omp <name> serve` on *port, choosing one when it is 0, and
// waits until it answers. Unless pinned, a server that exits at once gets one
// more try on another port.
func (m *modelGateway) startServer(ctx context.Context, bin, name string, port *int, pinned bool, health string, env []string, args ...string) (*gatewayProc, error) {
	for attempt := 0; ; attempt++ {
		if *port == 0 {
			free, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			*port = free.Addr().(*net.TCPAddr).Port
			free.Close()
		}
		addr := "127.0.0.1:" + strconv.Itoa(*port)
		p := &gatewayProc{name: name, output: &tailBuffer{max: 2048}, done: make(chan struct{})}
		// The context only makes configureChildProcess's Cancel legal; stop ends it.
		p.cmd = exec.CommandContext(context.Background(), bin, append([]string{name, "serve", "--bind", addr}, args...)...)
		p.cmd.Env = gatewayChildEnv(env)
		p.cmd.Dir = m.dir // no project settings or .env of the hub's own folder
		p.cmd.Stdout, p.cmd.Stderr = p.output, p.output
		p.cmd.WaitDelay = 2 * time.Second
		configureChildProcess(p.cmd)
		if err := startGatewayServer(p.cmd); err != nil {
			return nil, fmt.Errorf("start `omp %s serve`: %w", name, err)
		}
		go func() {
			_ = p.cmd.Wait()
			close(p.done)
		}()
		err := m.waitHealthy(ctx, p, "http://"+addr+health)
		if err == nil {
			go func() {
				<-p.done
				if !p.stopping.Load() {
					m.revive()
				}
			}()
			m.note("started " + name)
			return p, nil
		}
		m.stop(p, 5*time.Second)
		if errors.Is(err, errGatewayExited) && !pinned && attempt == 0 {
			*port = 0
			continue
		}
		if !pinned {
			*port = 0
		}
		return nil, fmt.Errorf("`omp %s serve` %w%s", name, err, m.lastOutput(p.output))
	}
}

func (m *modelGateway) waitHealthy(ctx context.Context, p *gatewayProc, url string) error {
	timeout := time.NewTimer(m.startWait)
	defer timeout.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if m.answers(ctx, url, "") && p.alive() {
			return nil
		}
		select {
		case <-p.done:
			return errGatewayExited
		case <-ctx.Done():
			return fmt.Errorf("not ready: %w", ctx.Err())
		case <-m.closing:
			return errGatewayClosed
		case <-timeout.C:
			return fmt.Errorf("did not answer within %s", m.startWait)
		case <-tick.C:
		}
	}
}

// revive restarts a server that died while jobs still use it.
func (m *modelGateway) revive() {
	for delay := 500 * time.Millisecond; ; delay = min(2*delay, 30*time.Second) {
		m.procMu.Lock()
		if !m.inUse() {
			m.procMu.Unlock()
			return
		}
		_, err := m.ensure(context.Background())
		m.procMu.Unlock()
		if err == nil {
			return
		}
		log.Printf("Warning: model gateway restart failed: %v", err)
		select {
		case <-m.closing:
			return
		case <-time.After(delay):
		}
	}
}

func (m *modelGateway) get(ctx context.Context, url, bearer string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := m.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, cloudMaxBody))
	return resp.StatusCode, body, err
}

func (m *modelGateway) answers(ctx context.Context, url, bearer string) bool {
	status, _, err := m.get(ctx, url, bearer)
	return err == nil && status == http.StatusOK
}

// awaitToken waits for the gateway to re-read the clients file, then checks that
// it serves every model: it lists a client exactly the granted models it has a
// login for.
func (m *modelGateway) awaitToken(ctx context.Context, addr, token, jobID string, client *gatewayClient) error {
	timeout := time.NewTimer(m.acceptWait)
	defer timeout.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		m.mu.Lock()
		current := m.clients[jobID] == client
		m.mu.Unlock()
		if !current {
			return fmt.Errorf("model gateway: the entry of job %s was replaced or pruned while waiting", jobID)
		}
		status, body, err := m.get(ctx, "http://"+addr+"/v1/models", token)
		if err == nil && status == http.StatusOK {
			return missingGatewayModel(body, client.Models)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.closing:
			return errGatewayClosed
		case <-timeout.C:
			last := fmt.Sprintf("status %d", status)
			if err != nil {
				last = err.Error()
			}
			return fmt.Errorf("`omp auth-gateway serve` did not accept the job's token within %s (%s); see `omp auth-gateway status`", m.acceptWait, last)
		case <-tick.C:
		}
	}
}

// gatewayMissingModelError names a granted model the gateway has no login for.
type gatewayMissingModelError struct{ Model, message string }

func (e *gatewayMissingModelError) Error() string { return e.message }

func missingGatewayModel(body []byte, models []string) error {
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return fmt.Errorf("model gateway: unreadable model list: %w", err)
	}
	served := make(map[string]bool, len(list.Data))
	for _, model := range list.Data {
		served[model.ID] = true
	}
	for _, model := range models {
		if !served[model] {
			provider, _, _ := strings.Cut(model, "/")
			return &gatewayMissingModelError{Model: model, message: fmt.Sprintf("the gateway cannot serve %s: omp on this machine has no login stored for %s (an API key in the environment alone does not count), or the model id is unknown. Log in with `omp auth-broker login %s`; store an API key with `omp auth import -`, given {\"version\":1,\"credentials\":[{\"provider\":%q,\"credential\":{\"type\":\"api_key\",\"key\":\"...\"}}]} on stdin (with a configured auth broker: `omp auth-broker migrate --from-local --include-env`); or name another model", model, provider, provider, provider)}
		}
	}
	return nil
}

func gatewayChildEnv(extra []string) []string {
	env := os.Environ()
	if path := childPathEnv(os.Getenv("PATH") != ""); path != "" {
		env = append(env, path)
	}
	return append(env, extra...)
}

func (m *modelGateway) checkOmp(ctx context.Context) (string, error) {
	bin, err := m.locate()
	if err != nil {
		return "", fmt.Errorf("model gateway needs omp on the hub's machine: install it or set OMP_BIN: %w", err)
	}
	out, err := m.run(ctx, bin, "--version")
	if err != nil {
		return "", err
	}
	if v := ompVersionPattern.FindStringSubmatch(out); v != nil {
		for i, want := range gatewayMinOmp {
			got, _ := strconv.Atoi(v[i+1])
			if got < want {
				return "", fmt.Errorf("omp %s on the hub's machine is too old for `omp auth-gateway serve --clients`: run `omp update` (needs %d.%d.%d or later)",
					v[0], gatewayMinOmp[0], gatewayMinOmp[1], gatewayMinOmp[2])
			}
			if got > want {
				break
			}
		}
	}
	return bin, nil
}

// run returns the trimmed stdout of a short omp command. Its output never goes
// into the error: `auth-broker token` prints a secret.
func (m *modelGateway) run(ctx context.Context, bin string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, m.startWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	configureChildProcess(cmd)
	cmd.Env = gatewayChildEnv(nil)
	cmd.Dir = m.dir
	cmd.WaitDelay = 2 * time.Second
	stderr := &tailBuffer{max: 2048}
	cmd.Stderr = stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("`omp %s` failed: %w%s", strings.Join(args, " "), err, m.lastOutput(stderr))
	}
	return strings.TrimSpace(string(out)), nil
}

func (m *modelGateway) lastOutput(output *tailBuffer) string {
	text := strings.TrimSpace(output.String())
	if m.brokerToken != "" {
		text = strings.ReplaceAll(text, m.brokerToken, "[redacted]")
	}
	text = bearerRegex.ReplaceAllString(text, "Bearer [redacted]")
	if text == "" {
		return ""
	}
	return ": " + text
}
