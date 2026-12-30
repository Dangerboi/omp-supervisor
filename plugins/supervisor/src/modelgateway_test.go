package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	gatewayFakeBrokerToken   = "fake-broker-secret"
	gatewayFakePrintedSecret = "fake-printed-secret"
)

var gatewayFakeServed = []string{"anthropic/claude-haiku-5-5", "openai/gpt-test"}

// TestModelGatewayFakeOmp is the fake omp: the script gatewayFixture writes
// runs this test binary with it.
func TestModelGatewayFakeOmp(t *testing.T) {
	dir := os.Getenv("MODELGATEWAY_FAKE_DIR")
	if dir == "" {
		t.Skip("run by another test")
	}
	args := flag.Args()
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(dir, name))
		return err == nil
	}
	value := func(name string) string {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == name {
				return args[i+1]
			}
		}
		return ""
	}
	switch strings.Join(args[:min(2, len(args))], " ") {
	case "--version":
		version, err := os.ReadFile(filepath.Join(dir, "version"))
		if err != nil {
			version = []byte("19.8.16")
		}
		fmt.Printf("omp/%s\n", version)
	case "auth-broker token":
		if exists("tokenfail") {
			fmt.Println(gatewayFakePrintedSecret)
			os.Exit(1)
		}
		fmt.Println(gatewayFakeBrokerToken)
	case "auth-broker serve":
		// No fake server outlives a failed test for long.
		time.AfterFunc(2*time.Minute, func() { os.Exit(1) })
		_ = http.ListenAndServe(value("--bind"), gatewayFakeBroker(gatewayFakeBrokerToken))
		os.Exit(1)
	case "auth-gateway serve":
		time.AfterFunc(2*time.Minute, func() { os.Exit(1) })
		if exists("hang") {
			time.Sleep(time.Hour)
		}
		bearer := os.Getenv("MODELGATEWAY_FAKE_BROKER_TOKEN")
		if bearer == "" {
			bearer = gatewayFakeBrokerToken
		}
		if exists("noisy") {
			fmt.Fprintf(os.Stderr, "Authorization: Bearer %s, broker token %s\n", gatewayFakePrintedSecret, bearer)
			os.Exit(1)
		}
		if url := os.Getenv("MODELGATEWAY_FAKE_BROKER_URL"); url != "" {
			req, err := http.NewRequest(http.MethodGet, url+"/v1/snapshot", nil)
			if err != nil {
				os.Exit(1)
			}
			req.Header.Set("Authorization", "Bearer "+bearer)
			resp, err := http.DefaultClient.Do(req)
			if err != nil || resp.StatusCode != http.StatusOK {
				fmt.Fprintf(os.Stderr, "AuthBrokerError: unauthorized (sent %s)\n", bearer)
				os.Exit(1)
			}
			resp.Body.Close()
		}
		clients := value("--clients")
		var mu sync.Mutex
		table, err := gatewayFakeClients(clients)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Cannot load --clients %s: %v\n", clients, err)
			os.Exit(1)
		}
		go func() {
			for range time.Tick(150 * time.Millisecond) {
				// A file omp cannot take revokes every client, silently.
				next, _ := gatewayFakeClients(clients)
				mu.Lock()
				table = next
				mu.Unlock()
			}
		}()
		if exists("stubborn") {
			signal.Ignore(syscall.SIGTERM)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", gatewayFakeHealth)
		mux.HandleFunc("/die", func(w http.ResponseWriter, r *http.Request) { os.Exit(1) })
		mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
			sum := sha256.Sum256([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")))
			mu.Lock()
			defer mu.Unlock()
			for _, c := range table {
				if c.TokenSHA256 != hex.EncodeToString(sum[:]) {
					continue
				}
				data := []map[string]string{}
				for _, id := range gatewayFakeServed {
					provider, _, _ := strings.Cut(id, "/")
					if c.Models == nil || slices.Contains(*c.Models, id) || slices.Contains(*c.Models, provider+"/*") {
						data = append(data, map[string]string{"id": id, "object": "model", "owned_by": provider})
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
				return
			}
			gatewayFakeUnauthorized(w)
		})
		_ = http.ListenAndServe(value("--bind"), mux)
		os.Exit(1)
	}
	os.Exit(0)
}

type gatewayFakeClient struct {
	TokenSHA256 string    `json:"tokenSha256"`
	Models      *[]string `json:"models"`
}

// gatewayFakeClients reads a clients file as omp does: one bad entry rejects it all.
func gatewayFakeClients(path string) (map[string]gatewayFakeClient, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var entries map[string]map[string]json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, err
	}
	table := map[string]gatewayFakeClient{}
	digests := map[string]bool{}
	for name, fields := range entries {
		for field := range fields {
			if field != "tokenSha256" && field != "models" && field != "accounts" {
				return nil, fmt.Errorf("%s: unknown field %q", name, field)
			}
		}
		raw, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}
		var c gatewayFakeClient
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, err
		}
		if sum, err := hex.DecodeString(c.TokenSHA256); err != nil || len(sum) != sha256.Size || digests[c.TokenSHA256] {
			return nil, fmt.Errorf("%s: bad tokenSha256", name)
		}
		if _, given := fields["models"]; given {
			if c.Models == nil {
				return nil, fmt.Errorf("%s: models is not a list", name)
			}
			for _, grant := range *c.Models {
				if provider, id, ok := strings.Cut(grant, "/"); !ok || provider == "" || id == "" {
					return nil, fmt.Errorf("%s: bad grant", name)
				}
			}
		}
		digests[c.TokenSHA256] = true
		table[name] = c
	}
	return table, nil
}

func gatewayFakeHealth(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, `{"ok":true,"version":"19.8.16"}`)
}

func gatewayFakeUnauthorized(w http.ResponseWriter) {
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
}

func gatewayFakeBroker(token string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/healthz":
			gatewayFakeHealth(w, r)
		case r.Header.Get("Authorization") != "Bearer "+token:
			gatewayFakeUnauthorized(w)
		default:
			_, _ = io.WriteString(w, `{"credentials":[]}`)
		}
	})
}

type gatewayFixture struct {
	fake, data string
	events     chan string
}

func newGatewayFixture(t *testing.T) *gatewayFixture {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fake omp is a shell script")
	}
	for _, env := range []string{"SUPERVISOR_AUTH_BROKER_URL", "OMP_AUTH_BROKER_URL", "SUPERVISOR_AUTH_BROKER_TOKEN", "OMP_AUTH_BROKER_TOKEN", "SUPERVISOR_AUTH_BROKER_TOKEN_FILE"} {
		t.Setenv(env, "")
	}
	t.Setenv("PI_CODING_AGENT_DIR", t.TempDir())
	f := &gatewayFixture{fake: t.TempDir(), data: t.TempDir(), events: make(chan string, 100)}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	log := posixQuote(filepath.Join(f.fake, "calls.log"))
	script := "#!/bin/sh\n" +
		"echo \"args: $* broker=$OMP_AUTH_BROKER_URL\" >> " + log + "\n" +
		// Under other names: TestMain unsets omp's broker variables in the fake.
		"exec env MODELGATEWAY_FAKE_BROKER_URL=\"$OMP_AUTH_BROKER_URL\" MODELGATEWAY_FAKE_BROKER_TOKEN=\"$OMP_AUTH_BROKER_TOKEN\" MODELGATEWAY_FAKE_DIR=" + posixQuote(f.fake) + " " + posixQuote(binary) + " -test.run='^TestModelGatewayFakeOmp$' -- \"$@\"\n"
	if err := os.WriteFile(filepath.Join(f.fake, "omp"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *gatewayFixture) gateway(t *testing.T) *modelGateway {
	t.Helper()
	m := newModelGateway(f.data)
	m.locate = func() (string, error) { return filepath.Join(f.fake, "omp"), nil }
	m.defaultBroker = ""
	m.note = func(event string) {
		select {
		case f.events <- event:
		default:
		}
	}
	t.Cleanup(m.Close)
	return m
}

func (f *gatewayFixture) await(t *testing.T, want string) {
	t.Helper()
	deadline := time.After(20 * time.Second)
	for {
		select {
		case event := <-f.events:
			if event == want {
				return
			}
		case <-deadline:
			t.Fatalf("never saw %q", want)
		}
	}
}

func (f *gatewayFixture) calls(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.fake, "calls.log"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func (f *gatewayFixture) entries(t *testing.T) map[string]gatewayClient {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.data, "gateway-clients.json"))
	if err != nil {
		t.Fatal(err)
	}
	var entries map[string]gatewayClient
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatalf("clients file: %v", err)
	}
	return entries
}

func acquireGateway(t *testing.T, m *modelGateway, jobID string) *gatewayLease {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lease, err := m.Acquire(ctx, jobID, []string{gatewayFakeServed[0]})
	if err != nil {
		t.Fatalf("acquire %s: %v", jobID, err)
	}
	return lease
}

func gatewayStatus(t *testing.T, m *modelGateway, lease *gatewayLease) int {
	t.Helper()
	status, _, err := m.get(context.Background(), "http://"+lease.Addr+"/v1/models", lease.Token)
	if err != nil {
		t.Fatalf("gateway: %v", err)
	}
	return status
}

func TestModelGatewayLeases(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	a, b := acquireGateway(t, m, "job_a"), acquireGateway(t, m, "job_b")
	if a.Addr != b.Addr || a.Token == b.Token {
		t.Fatalf("leases: %s %s, tokens equal %v", a.Addr, b.Addr, a.Token == b.Token)
	}
	if got := gatewayStatus(t, m, a); got != http.StatusOK {
		t.Fatalf("first token after the second lease: %d", got)
	}
	info, err := os.Stat(filepath.Join(f.data, "gateway-clients.json"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("clients file mode: %v", info.Mode())
	}
	m.Revoke("job_a")
	m.Revoke("job_a")
	for deadline := time.Now().Add(10 * time.Second); gatewayStatus(t, m, a) != http.StatusUnauthorized; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the revoked token still works")
		}
	}
	if got := gatewayStatus(t, m, b); got != http.StatusOK {
		t.Fatalf("the other token after the revoke: %d", got)
	}
	if entries := f.entries(t); len(entries) != 1 || entries["job_b"].TokenSHA256 == "" {
		t.Fatalf("after release: %v", entries)
	}
	if got := f.entries(t)["job_b"].Models; !slices.Equal(got, []string{gatewayFakeServed[0]}) {
		t.Fatalf("granted models: %v", got)
	}
	again := acquireGateway(t, m, "job_b")
	if got := gatewayStatus(t, m, again); got != http.StatusOK {
		t.Fatalf("new token: %d", got)
	}
	if calls := f.calls(t); strings.Count(calls, "args: auth-gateway serve") != 1 || strings.Count(calls, "args: auth-broker serve") != 1 {
		t.Fatalf("servers started more than once:\n%s", calls)
	}
}

func TestModelGatewayRestartsDeadGateway(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	lease := acquireGateway(t, m, "job_a")
	f.await(t, "started auth-gateway")
	_, _, _ = m.get(context.Background(), "http://"+lease.Addr+"/die", "")
	f.await(t, "started auth-gateway")
	if got := gatewayStatus(t, m, lease); got != http.StatusOK {
		t.Fatalf("token after the restart: %d", got)
	}
}

func TestModelGatewayPrunesAfterHubRestart(t *testing.T) {
	f := newGatewayFixture(t)
	first := f.gateway(t)
	old := acquireGateway(t, first, "job_live")
	acquireGateway(t, first, "job_dead")
	first.Close()
	kept := f.entries(t)["job_live"].TokenSHA256

	second := f.gateway(t)
	second.Prune(func(jobID string) bool { return jobID == "job_live" })
	if entries := f.entries(t); len(entries) != 1 || entries["job_live"].TokenSHA256 != kept {
		t.Fatalf("after prune: %v", entries)
	}
	fresh := acquireGateway(t, second, "job_live")
	if entries := f.entries(t); len(entries) != 1 || entries["job_live"].TokenSHA256 == kept {
		t.Fatalf("reconnect did not replace the entry: %v", entries)
	}
	if fresh.Token == old.Token {
		t.Fatal("token reused")
	}
}

func TestModelGatewayKeepsSecretsOutOfFilesAndArguments(t *testing.T) {
	f := newGatewayFixture(t)
	lease := acquireGateway(t, f.gateway(t), "job_a")
	for _, root := range []string{f.data, f.fake} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for name, secret := range map[string]string{"job token": lease.Token, "broker token": gatewayFakeBrokerToken} {
				if strings.Contains(string(data), secret) {
					t.Errorf("%s holds the %s", path, name)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestModelGatewayUsesExistingBroker(t *testing.T) {
	broker := httptest.NewServer(gatewayFakeBroker(gatewayFakeBrokerToken))
	defer broker.Close()
	for name, use := range map[string]func(*testing.T, *modelGateway){
		"configured": func(t *testing.T, _ *modelGateway) { t.Setenv("SUPERVISOR_AUTH_BROKER_URL", broker.URL) },
		"default":    func(_ *testing.T, m *modelGateway) { m.defaultBroker = broker.URL },
	} {
		t.Run(name, func(t *testing.T) {
			f := newGatewayFixture(t)
			m := f.gateway(t)
			use(t, m)
			acquireGateway(t, m, "job_a")
			calls := f.calls(t)
			if strings.Contains(calls, "args: auth-broker serve") {
				t.Fatalf("started a second broker:\n%s", calls)
			}
			for _, line := range strings.Split(calls, "\n") {
				if strings.HasPrefix(line, "args: auth-gateway serve") && !strings.HasSuffix(line, "broker="+broker.URL) {
					t.Fatalf("gateway was not pointed at the broker: %s", line)
				}
			}
		})
	}
}

func TestModelGatewayThatNeverAnswers(t *testing.T) {
	f := newGatewayFixture(t)
	broker := httptest.NewServer(gatewayFakeBroker(gatewayFakeBrokerToken))
	defer broker.Close()
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", broker.URL)
	if err := os.WriteFile(filepath.Join(f.fake, "hang"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	m := f.gateway(t)
	// Also bounds `omp --version`, so it cannot be tiny.
	m.startWait = 3 * time.Second
	done := make(chan error, 1)
	go func() {
		_, err := m.Acquire(context.Background(), "job_a", []string{gatewayFakeServed[0]})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "did not answer") {
			t.Fatalf("error: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Acquire is still waiting")
	}
	if entries := f.entries(t); len(entries) != 0 {
		t.Fatalf("entry left behind: %v", entries)
	}
}

func TestModelGatewayRefusals(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	if _, err := m.Acquire(context.Background(), "job_a", nil); err == nil {
		t.Fatal("an empty model list was accepted")
	}
	_, err := m.Acquire(context.Background(), "job_a", []string{gatewayFakeServed[0], "mistral/large"})
	if err == nil || !strings.Contains(err.Error(), "omp auth-broker login mistral") {
		t.Fatalf("model without a login: %v", err)
	}
	if !strings.Contains(err.Error(), "environment alone does not count") || !strings.Contains(err.Error(), "omp auth import -") {
		t.Fatalf("no way to store an API key is named: %v", err)
	}
	_, err = m.Acquire(context.Background(), "job_a", []string{"anthropic/*"})
	if err == nil || !strings.Contains(err.Error(), "is not provider/id") {
		t.Fatalf("wildcard grant: %v", err)
	}
	if entries := f.entries(t); len(entries) != 0 {
		t.Fatalf("entry left behind: %v", entries)
	}

	old := newGatewayFixture(t)
	if err := os.WriteFile(filepath.Join(old.fake, "version"), []byte("18.11.1"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = old.gateway(t).Acquire(context.Background(), "job_a", []string{gatewayFakeServed[0]})
	if err == nil || !strings.Contains(err.Error(), "omp update") {
		t.Fatalf("old omp: %v", err)
	}
	if strings.Contains(old.calls(t), "serve") {
		t.Fatal("an old omp was asked to serve")
	}
}

// hubGatewayIs makes m the hub's gateway, on a system whose servers outlive the hub or end with it.
func hubGatewayIs(t *testing.T, m *modelGateway, orphans bool) {
	keepHubGlobals(t)
	modelGatewayMu.Lock()
	globalModelGateway, gatewayLeavesOrphans = m, orphans
	modelGatewayMu.Unlock()
	t.Cleanup(func() { hubStopping.Store(false) })
}

// exited runs the hub's stop and is closed once it reaches its exit, which must be with 0.
func exited(t *testing.T, stopped <-chan os.Signal) <-chan struct{} {
	done := make(chan struct{})
	go closeGatewayOnStop(stopped, func(code int) {
		if code != 0 {
			t.Errorf("exit %d", code)
		}
		close(done)
	})
	return done
}

// pids are the gateway's and the broker's servers as the hub recorded them.
func (f *gatewayFixture) pids(t *testing.T) (gateway, broker int) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.data, "gateway-servers.json"))
	if err != nil {
		t.Fatal(err)
	}
	var servers map[string]struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &servers); err != nil {
		t.Fatal(err)
	}
	return servers["auth-gateway"].PID, servers["auth-broker"].PID
}

// stubbornGateway is a running gateway that ignores being asked to stop, so closing it takes the
// seconds the hub gives it before it is killed. The test kills it when it ends.
func stubbornGateway(t *testing.T, f *gatewayFixture) *modelGateway {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.fake, "stubborn"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	m := f.gateway(t)
	// Only a gateway that may outlive its hub records its servers.
	m.orphans = true
	acquireGateway(t, m, "job_a")
	pid, _ := f.pids(t)
	t.Cleanup(func() { killProcessGroup(pid) })
	return m
}

func within(done <-chan struct{}, limit time.Duration) bool {
	select {
	case <-done:
		return true
	case <-time.After(limit):
		return false
	}
}

func TestModelGatewayStopsWithTheHub(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	hubGatewayIs(t, m, true)
	acquireGateway(t, m, "job_a")
	stopped := make(chan os.Signal, 1)
	stopped <- os.Interrupt
	if !within(exited(t, stopped), 10*time.Second) {
		t.Fatal("no exit")
	}
	f.await(t, "stopped auth-gateway")
	f.await(t, "stopped auth-broker")
}

func TestStoppingTheHubDoesNotWaitForASlowGateway(t *testing.T) {
	for _, c := range []struct {
		name    string
		orphans bool
		limit   time.Duration
		signals int
	}{
		{"the limit", true, 200 * time.Millisecond, 1},
		{"a second signal", true, time.Hour, 2},
		{"the servers end with the hub", false, time.Hour, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newGatewayFixture(t)
			m := stubbornGateway(t, f)
			hubGatewayIs(t, m, c.orphans)
			hubStopLimit = c.limit
			stopped := make(chan os.Signal, 2)
			done := exited(t, stopped)
			for range c.signals {
				stopped <- os.Interrupt
			}
			// The server is killed only after 5s.
			if !within(done, 3*time.Second) {
				t.Fatal("still running")
			}
		})
	}
}

func TestAHubThatIsStoppingLaunchesNothing(t *testing.T) {
	keepHubGlobals(t)
	f := newGatewayFixture(t)
	hubGatewayIs(t, f.gateway(t), true)
	stopped := make(chan os.Signal, 1)
	stopped <- os.Interrupt
	if !within(exited(t, stopped), 10*time.Second) {
		t.Fatal("no exit")
	}
	if _, err := startJob(jobSpec{Prompt: "x", Machine: "nowhere"}); err == nil || !strings.Contains(err.Error(), "stopping") {
		t.Fatalf("launch while stopping: %v", err)
	}
}

func TestModelGatewayStopsWhenIdle(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	m.idle = 10 * time.Millisecond
	acquireGateway(t, m, "job_a")
	m.Revoke("job_a")
	f.await(t, "stopped auth-gateway")
	f.await(t, "stopped auth-broker")
	acquireGateway(t, m, "job_b")
}

func TestModelGatewayErrorsHideSecrets(t *testing.T) {
	for marker, wantOutput := range map[string]bool{"noisy": true, "tokenfail": false} {
		t.Run(marker, func(t *testing.T) {
			f := newGatewayFixture(t)
			if err := os.WriteFile(filepath.Join(f.fake, marker), nil, 0600); err != nil {
				t.Fatal(err)
			}
			_, err := f.gateway(t).Acquire(context.Background(), "job_a", []string{gatewayFakeServed[0]})
			if err == nil {
				t.Fatal("acquired")
			}
			for _, secret := range []string{gatewayFakePrintedSecret, gatewayFakeBrokerToken} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error holds a secret: %v", err)
				}
			}
			if wantOutput && !strings.Contains(err.Error(), "broker token [redacted]") {
				t.Errorf("the server's output is missing: %v", err)
			}
		})
	}
}

func TestModelGatewayPassesOverDefaultBrokerWithAnotherToken(t *testing.T) {
	broker := httptest.NewServer(gatewayFakeBroker("another-users-token"))
	defer broker.Close()
	f := newGatewayFixture(t)
	m := f.gateway(t)
	m.defaultBroker = broker.URL
	acquireGateway(t, m, "job_a")
	if calls := f.calls(t); !strings.Contains(calls, "args: auth-broker serve") {
		t.Fatalf("no broker of its own:\n%s", calls)
	}
}

func TestModelGatewayNamesRefusingBroker(t *testing.T) {
	broker := httptest.NewServer(gatewayFakeBroker(gatewayFakeBrokerToken))
	defer broker.Close()
	f := newGatewayFixture(t)
	t.Setenv("SUPERVISOR_AUTH_BROKER_URL", broker.URL)
	t.Setenv("OMP_AUTH_BROKER_TOKEN", "stale-broker-token")
	_, err := f.gateway(t).Acquire(context.Background(), "job_a", []string{gatewayFakeServed[0]})
	if err == nil || !strings.Contains(err.Error(), broker.URL) || !strings.Contains(err.Error(), "OMP_AUTH_BROKER_TOKEN") {
		t.Fatalf("error: %v", err)
	}
	if strings.Contains(err.Error(), "stale-broker-token") {
		t.Fatalf("error holds the token: %v", err)
	}
}

func TestModelGatewayPruneStopsRecordedServers(t *testing.T) {
	f := newGatewayFixture(t)
	first := f.gateway(t)
	first.orphans = true
	acquireGateway(t, first, "job_a")
	gateway, broker := f.pids(t)
	want := []int{gateway, broker}

	// The first hub is not closed, as after a kill. Nothing is signalled here.
	second := f.gateway(t)
	second.orphans = true
	var stopped []int
	second.stopOrphan = func(pid int) { stopped = append(stopped, pid) }
	second.Prune(func(string) bool { return true })
	if !slices.Equal(stopped, want) {
		t.Fatalf("stopped %v, want %v", stopped, want)
	}
	if entries := f.entries(t); len(entries) != 1 {
		t.Fatalf("entries after the probe: %v", entries)
	}
}

func TestModelGatewayPruneSparesStrangers(t *testing.T) {
	stranger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" && r.URL.Path != "/v1/healthz" {
			gatewayFakeUnauthorized(w)
		}
	}))
	defer stranger.Close()
	f := newGatewayFixture(t)
	port := stranger.Listener.Addr().(*net.TCPAddr).Port
	record := fmt.Sprintf(`{"auth-gateway":{"pid":111,"port":%d},"auth-broker":{"pid":222,"port":%d}}`, port, port)
	if err := os.WriteFile(filepath.Join(f.data, "gateway-servers.json"), []byte(record), 0600); err != nil {
		t.Fatal(err)
	}
	m := f.gateway(t)
	m.orphans = true
	m.acceptWait = 300 * time.Millisecond
	m.stopOrphan = func(pid int) { t.Errorf("signalled %d", pid) }
	m.Prune(func(string) bool { return true })
}

// TestModelGatewayFakeHub is the hub the next test kills.
func TestModelGatewayFakeHub(t *testing.T) {
	fake := os.Getenv("MODELGATEWAY_HUB_FAKE")
	if fake == "" {
		t.Skip("run by another test")
	}
	f := &gatewayFixture{fake: fake, data: os.Getenv("MODELGATEWAY_HUB_DATA"), events: make(chan string, 100)}
	m := f.gateway(t)
	acquireGateway(t, m, "job_a")
	fmt.Printf("ports %d %d\n", m.gatewayPort, m.brokerPort)
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func TestModelGatewayServersEndWithTheHub(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("elsewhere Prune stops them")
	}
	f := newGatewayFixture(t)
	hub := exec.Command(os.Args[0], "-test.run=^TestModelGatewayFakeHub$")
	hub.Env = append(os.Environ(), "MODELGATEWAY_HUB_FAKE="+f.fake, "MODELGATEWAY_HUB_DATA="+f.data)
	stdin, err := hub.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := hub.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := hub.Start(); err != nil {
		t.Fatal(err)
	}
	// A hub that never reports is ended, which ends the read below.
	watchdog := time.AfterFunc(time.Minute, func() { _ = hub.Process.Kill() })
	defer watchdog.Stop()
	var gatewayPort, brokerPort int
	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		if _, err := fmt.Sscanf(lines.Text(), "ports %d %d", &gatewayPort, &brokerPort); err == nil {
			break
		}
	}
	_ = hub.Process.Kill()
	_ = hub.Wait()
	if gatewayPort == 0 || brokerPort == 0 {
		t.Fatal("the hub started no servers")
	}
	deadline := time.After(20 * time.Second)
	for _, port := range []int{gatewayPort, brokerPort} {
		for {
			conn, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
			if err != nil {
				break
			}
			conn.Close()
			select {
			case <-deadline:
				t.Fatalf("a server on port %d outlived the hub", port)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

func TestGatewayLeavesAPortThatStaysTaken(t *testing.T) {
	f := newGatewayFixture(t)
	m := f.gateway(t)
	m.orphans = true
	moved := make(chan string, 10)
	m.moved = func(jobID string) { moved <- jobID }
	held := acquireGateway(t, m, "job_held")
	defer m.Revoke("job_held")
	// The gateway dies and another process takes its port. Until it has, a new gateway only fails.
	noisy := filepath.Join(f.fake, "noisy")
	if err := os.WriteFile(noisy, nil, 0600); err != nil {
		t.Fatal(err)
	}
	pid, _ := f.pids(t)
	killProcessGroup(pid)
	var taken net.Listener
	var err error
	for deadline := time.Now().Add(10 * time.Second); taken == nil; {
		if taken, err = net.Listen("tcp", held.Addr); err != nil && time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	defer taken.Close()
	go func() {
		for {
			conn, err := taken.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	if err := os.Remove(noisy); err != nil {
		t.Fatal(err)
	}

	var lease *gatewayLease
	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		lease, err = m.Acquire(ctx, "job_new", []string{gatewayFakeServed[0]})
		cancel()
		if err == nil {
			break
		}
	}

	if err != nil {
		t.Fatalf("no new job gets the gateway while another holds its old port: %v", err)
	}
	defer m.Revoke("job_new")
	if lease.Addr == held.Addr {
		t.Errorf("the lease names the taken port %s", lease.Addr)
	}
	if _, kept := f.entries(t)["job_held"]; kept || len(moved) != 1 || <-moved != "job_held" {
		t.Errorf("the lease on the given-up port is not revoked: entry kept=%v", kept)
	}
}
