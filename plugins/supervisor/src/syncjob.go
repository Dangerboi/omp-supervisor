package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	syncPreparing    = "preparing"
	syncSetup        = "setup"
	syncWorking      = "working"
	syncReconnecting = "reconnecting"
	syncCollecting   = "collecting"
	syncLanding      = "landing"

	syncPromptPrefix = "You are working in a copy of the repository, made for this job. Uncommitted work is brought back to the original by itself when you finish, so do not push."
)

var (
	syncCollectLimit = 5 * time.Minute
	// syncLaunchLimit is all `run` spends on a synced job before it answers. Below the plugin's 10 minutes
	// with room for what ctx does not reach: the destination's model policy and this machine's omp.
	syncLaunchLimit   = 8 * time.Minute
	syncRetryDelay    = time.Second
	syncRetryDelayMax = 30 * time.Second
	syncStopGrace     = 10 * time.Second
)

// syncTasks counts the background work of synced jobs, so tests can wait before they drop a store.
var syncTasks sync.WaitGroup

func goSync(task func()) {
	syncTasks.Add(1)
	go func() {
		defer syncTasks.Done()
		task()
	}()
}

var hubIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

type syncSpec struct {
	From       string
	AllowLarge bool
	// Land is "branch" when the call asks the work to wait, "apply" for the change to reach the
	// folder as uncommitted edits, else empty.
	Land string
	// Attached says the change is applied only while the calling session still reads the job.
	Attached bool
	// Slot is the place that place reserved for this launch.
	Slot string
	// Needs are what a host chosen for this call must have.
	Needs []string
	agent *agentSpec
	// prior is set by a continuation, which reuses the finished job's checkout.
	prior *jobSync
	// commit replaces HEAD as what a proposal job gets, and propose marks that job.
	commit  string
	propose *proposalState
}

type syncEnd struct {
	Status            string `json:"status"`
	ExitCode          int    `json:"exit_code"`
	TerminationReason string `json:"termination_reason,omitempty"`
}

// jobSync is guarded by the job's mu. Its report is the job's own Report.
type jobSync struct {
	From      string `json:"from"`
	Phase     string `json:"phase,omitempty"`
	Root      string `json:"root"`
	CommonDir string `json:"common_dir"`
	Subdir    string `json:"subdir,omitempty"`
	Branch    string `json:"branch,omitempty"`
	Head      string `json:"head,omitempty"`
	Base      string `json:"base"`
	RepoKey   string `json:"repo_key"`

	// Held is set on a job that had to wait for a host.
	Held *heldLaunch `json:"held,omitempty"`

	// Placement is how the host was chosen; a continuation makes no choice and has none.
	Placement *placement `json:"placement,omitempty"`

	// CheckoutID is the job the host filed the checkout under: a continuation keeps the first job's.
	CheckoutID string `json:"checkout_id"`
	// The commands and env file the launch chose, which a continuation and a later check keep.
	Setup        string     `json:"setup,omitempty"`
	Check        string     `json:"check,omitempty"`
	Platform     string     `json:"platform,omitempty"`
	EnvFile      string     `json:"env_file,omitempty"`
	Checkout     string     `json:"checkout,omitempty"`
	Kind         string     `json:"kind,omitempty"`
	HostCopy     string     `json:"host_copy,omitempty"`
	Pending      *syncEnd   `json:"pending,omitempty"`
	Result       string     `json:"result,omitempty"`
	ResultBranch string     `json:"result_branch,omitempty"`
	Changed      *bool      `json:"changed,omitempty"`
	Extras       int        `json:"extras,omitempty"`
	Warnings     []hostNote `json:"warnings,omitempty"`
	Error        hostNote   `json:"error"`
	// Discard marks a job that never ran and still has a snapshot or host checkout to remove.
	Discard bool `json:"discard,omitempty"`
	// Attempts and LastError describe the current reconnect.
	Attempts  int      `json:"attempts,omitempty"`
	LastError hostNote `json:"last_error"`
	// Resumes counts the resumes since the agent last finished a tool step.
	Resumes int `json:"resumes,omitempty"`
	// Resume is the session the current omp was asked for; another id in its state means it forked.
	Resume string `json:"resume,omitempty"`
	// PickID marks a host whose omp takes a session id the hub picks.
	PickID bool `json:"pick_id,omitempty"`
	// Unsent is the prompt of the current launch until omp has it in the session.
	Unsent string `json:"unsent,omitempty"`
	// HostLive marks that the host may still run this job's omp or command: it is stopped before collecting.
	HostLive bool `json:"host_live,omitempty"`
	// LaunchID names the last launch line written for the job.
	LaunchID string    `json:"launch_id,omitempty"`
	Agent    *jobAgent `json:"agent,omitempty"`
	// Access is what the job's models run on; a continuation keeps it.
	Access *modelAccess `json:"access,omitempty"`
	// Land is "branch" for work that must wait on its branch, "apply" for work that is written into
	// the folder instead.
	Land     string `json:"land,omitempty"`
	Attached bool   `json:"attached,omitempty"`
	// Unread says that no session has read an attached continuation yet: it needs one to be applied,
	// and the limit on an unread job does not run before the first read.
	Unread bool `json:"unread,omitempty"`
	// Unstarted says the job ended before omp ran.
	Unstarted bool `json:"unstarted,omitempty"`
	// When the calling session last read an attached job, and whether it then said it is ending.
	seen time.Time
	gone bool
	// SetupBase is the commit that holds what setup left, and FrameBase the result an earlier landing
	// took: a landing merges what came after the newest of them.
	SetupBase string `json:"setup_base,omitempty"`
	FrameBase string `json:"frame_base,omitempty"`
	// Unfinished names what the agent left half done, which keeps the work from landing.
	Unfinished []string   `json:"unfinished,omitempty"`
	Landing    *landState `json:"landing,omitempty"`
	// Repair is replaced, never changed, so that a copy of jobSync can be read without the lock.
	Repair *repairRecord `json:"repair,omitempty"`
	// LandCheckout says the host may still hold the checkout the check ran in.
	LandCheckout bool `json:"land_checkout,omitempty"`
	// Landed marks work the user's branch has taken, so the checkout is not needed any more.
	Landed bool `json:"landed,omitempty"`
	// Removed is when the host's checkout was deleted.
	Removed  time.Time      `json:"removed,omitempty"`
	Proposal *proposalState `json:"proposal,omitempty"`
	// Notice is what the user has to be told besides the job's own report.
	Notice hostNote `json:"notice"`
	// Mail holds the job's messages for a parent session that is not registered.
	Mail []string `json:"team_mail,omitempty"`
	// MailBytes is what the job's agent wrote of them, MailLeftOut how many did not fit.
	MailBytes   int `json:"team_mail_bytes,omitempty"`
	MailLeftOut int `json:"team_mail_left_out,omitempty"`
	// NoTeam is set when a tool cap of the access policy leaves the job without the team tool.
	NoTeam bool `json:"no_team,omitempty"`
	// CollectedLate marks work that came back after the job's end was reported.
	CollectedLate bool `json:"collected_late,omitempty"`
	// Removing is when a removal of the host's checkout began that is not known to have left it whole.
	Removing time.Time `json:"removing,omitempty"`
	// Kept says why the last removal of the checkout did not happen.
	Kept hostNote `json:"kept"`

	cancel   context.CancelFunc
	launched chan struct{}
	removing bool
	// loading is set while the store loads, when nothing outside it may be reached.
	loading bool
	// dropCause says why the hub itself ended the connection to the running omp.
	dropCause string
	// busySince is the first of the launches the host has refused as busy since the last one it took.
	busySince time.Time
}

// gitRoot is where to run git for the job's repository: a linked worktree can be removed while its
// job runs, and the common dir keeps the refs.
func (st *jobSync) gitRoot() string {
	if _, err := os.Stat(st.Root); errors.Is(err, os.ErrNotExist) {
		return st.CommonDir
	}
	return st.Root
}

// frame is the commit a landing of the job merges from.
func (st *jobSync) frame() string {
	return firstNonEmpty(st.FrameBase, st.SetupBase, st.Base)
}

func syncArg(args map[string]any) (*syncSpec, error) {
	raw, ok := args["sync"]
	if !ok || raw == nil {
		return nil, nil
	}
	options, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf(`sync must be an object, such as {} or {"from": "commit"}`)
	}
	spec := &syncSpec{From: "working"}
	for key, value := range options {
		if key == "allow_large" {
			allow, ok := value.(bool)
			if !ok {
				return nil, fmt.Errorf("sync.allow_large must be true or false")
			}
			spec.AllowLarge = allow
			continue
		}
		if key == "agent" {
			if value == nil {
				continue
			}
			agent, err := parseAgentSpec(value)
			if err != nil {
				return nil, err
			}
			spec.agent = agent
			continue
		}
		if key == "land" {
			land, _ := value.(string)
			if land != "auto" && land != "branch" && land != landApply {
				return nil, fmt.Errorf(`sync.land must be "auto", "branch" or "apply"`)
			}
			if land != "auto" {
				spec.Land = land
			}
			continue
		}
		if key == "attached" {
			attached, ok := value.(bool)
			if !ok {
				return nil, fmt.Errorf("sync.attached must be true or false")
			}
			spec.Attached = attached
			continue
		}
		if key == "slot" {
			slot, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("sync.slot must be a string")
			}
			spec.Slot = slot
			continue
		}
		if key == "needs" {
			const want = "sync.needs must be a list of non-empty strings"
			list, ok := value.([]any)
			if !ok && value != nil {
				return nil, errors.New(want)
			}
			for _, item := range list {
				need, _ := item.(string)
				if need == "" {
					return nil, errors.New(want)
				}
				spec.Needs = append(spec.Needs, need)
			}
			continue
		}
		if key != "from" {
			return nil, fmt.Errorf(`sync has no option %q; it takes from: "working" (the default) or "commit", land, allow_large, needs and agent`, key)
		}
		from, _ := value.(string)
		if from != "working" && from != "commit" {
			return nil, fmt.Errorf(`sync.from must be "working" or "commit"`)
		}
		spec.From = from
	}
	return spec, nil
}

func (spec jobSpec) childPrompt() string {
	if spec.Sync == nil {
		return spec.Prompt
	}
	return syncPromptPrefix + "\n\n" + spec.Prompt
}

func (s *jobSync) next() *jobSync {
	frame := s.FrameBase
	var repair *repairRecord
	if s.Repair != nil {
		carried := *s.Repair
		carried.Done, carried.Confirmed = false, false
		repair = &carried
	}
	if s.Landing != nil && s.Landing.Held {
		frame = s.Landing.FrameResult
		if repair != nil {
			repair.Undecided = nil
		}
	}
	return &jobSync{
		SetupBase: s.SetupBase, FrameBase: frame, Land: s.Land, Attached: s.Attached, Unread: s.Attached, Repair: repair,
		From: s.From, Root: s.Root, CommonDir: s.CommonDir, Subdir: s.Subdir, Branch: s.Branch, Head: s.Head,
		Base: s.Base, RepoKey: s.RepoKey, CheckoutID: s.CheckoutID, Checkout: s.Checkout, Kind: s.Kind, HostCopy: s.HostCopy,
		Setup: s.Setup, Check: s.Check, Platform: s.Platform, EnvFile: s.EnvFile, Agent: s.Agent, Access: s.Access, PickID: s.PickID,
	}
}

// copyLocked is a copy that reading does not share with the job's own.
func (s *jobSync) copyLocked() jobSync {
	st := *s
	if st.Pending != nil {
		pending := *st.Pending
		st.Pending = &pending
	}
	if st.Landing != nil {
		landing := *st.Landing
		st.Landing = &landing
	}
	return st
}

// repairingLocked reports the author at work on a repair, or about to be resumed for one.
func (s *jobSync) repairingLocked() bool {
	return s.Landing != nil && s.Landing.State == landRepairing &&
		(s.Phase == syncWorking || s.Phase == syncReconnecting && s.LastError.Text == "")
}

func (j *Job) phaseLocked() string {
	if j.Sync == nil {
		return ""
	}
	return j.Sync.Phase
}

// endingLocked reports a synced job whose agent is over and whose work is not back yet.
func (j *Job) endingLocked() bool {
	return j.Sync != nil && j.Sync.Pending != nil
}

func (j *Job) syncViewLocked() map[string]any {
	st := j.Sync
	if st == nil {
		return nil
	}
	view := map[string]any{"host": j.Machine, "base": st.Base}
	for key, value := range map[string]string{
		"phase": st.Phase, "checkout": st.Checkout, "kind": st.Kind, "result": st.Result, "branch": st.ResultBranch,
	} {
		if value != "" {
			view[key] = value
		}
	}
	for key, note := range map[string]hostNote{"error": st.Error, "kept": st.Kept} {
		if note.Text != "" {
			view[key] = note
		}
	}
	if st.Agent != nil {
		view["agent"] = st.Agent.Name
	}
	if p := st.Proposal; p != nil && j.Status != "running" {
		proposal := map[string]any{"state": firstNonEmpty(p.State, "checking")}
		if p.Reason.Text != "" {
			proposal["reason"] = p.Reason
		}
		view["proposal"] = proposal
	}
	if st.Changed != nil {
		view["changed"] = *st.Changed
	}
	if st.Extras > 0 {
		view["extras"] = st.Extras
	}
	if n := len(st.Mail) + st.MailLeftOut; n > 0 {
		view["message_count"] = n
	}
	if st.Unstarted {
		view["unstarted"] = true
	}
	if j.Status != "running" || st.Landing != nil {
		view["landed"] = st.Landed
	}
	if l := st.Landing; l != nil {
		landed := map[string]any{"state": l.State, "verified": l.Verified, "branch": st.Branch}
		if st.Land == landApply {
			landed["apply"] = true
		}
		if l.State == landLanded && !l.Applied {
			landed["commit"] = l.Commit
			if l.HooksChanged {
				landed["hooks_changed"] = true
			}
		}
		if l.Reason.Text != "" {
			landed["reason"] = l.Reason
		}
		if l.Partial != "" {
			landed["partial"] = l.Partial
		}
		if tries := st.Repair.triesOf(j.ID); tries > 0 {
			landed["tries"] = tries
		}
		if l.Handed {
			// The frame of what the job's branch holds.
			landed["handed"], landed["since"] = true, st.frame()
		}
		view["landing"] = landed
	}
	if !st.Removed.IsZero() {
		view["removed"] = st.Removed.UTC().Format(time.RFC3339)
	}
	if st.repairingLocked() {
		view["phase"] = landRepairing
	} else if st.Phase == syncReconnecting {
		view["attempts"], view["last_error"] = st.Attempts, st.LastError
	}
	if len(st.Warnings) > 0 {
		view["warnings"] = slices.Clone(st.Warnings)
	}
	return view
}

func syncDataDir() string {
	if globalStore != nil {
		return filepath.Dir(globalStore.dataDir)
	}
	if dir := os.Getenv("SUPERVISOR_DATA_DIR"); dir != "" {
		return dir
	}
	return filepath.Join(homeDir(), ".omp", "supervisor")
}

// hubID names this hub in the ownership marker a host keeps for each checkout.
func hubID() (string, error) {
	dir := syncDataDir()
	path := filepath.Join(dir, "hub-id")
	if id, err := readHubID(path); !errors.Is(err, os.ErrNotExist) {
		return id, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, "hub-id-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(hex.EncodeToString(random[:]))
	if err := errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return "", err
	}
	// Linking fails when the file exists, so the first writer wins and none sees it half written.
	if err := os.Link(tmp.Name(), path); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	return readHubID(path)
}

func readHubID(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if !hubIDPattern.MatchString(id) {
		return "", fmt.Errorf("%s does not hold a hub id; delete it and launch again", path)
	}
	return id, nil
}

func syncRepoKey(hub, commonDir string) string {
	sum := sha256.Sum256([]byte(hub + "\x00" + commonDir))
	return hex.EncodeToString(sum[:8])
}

// startSyncJob takes the snapshot while the caller waits, so it holds the files as they were, and
// leaves the transfer to a goroutine.
func startSyncJob(spec jobSpec, remote *remoteMachine, job *Job, limit time.Duration, want modelWanted) (_ *Job, err error) {
	store := globalStore
	// release is a held job whose host may have answered: it takes every step here again, with the
	// snapshot the job has.
	release := spec.release
	base, cwd := context.Background(), ""
	if release != nil {
		base = release.ctx
	} else {
		if strings.TrimSpace(spec.CWD) == "" {
			return nil, fmt.Errorf("sync needs cwd: the folder on the Supervisor host of the repository to copy")
		}
		if cwd, err = resolveJobCwd(spec.CWD); err != nil {
			return nil, err
		}
	}
	// Every step before the answer shares one limit: each has its own, and together they pass the plugin's.
	placed := spec.placed
	var ctx context.Context
	if placed != nil {
		ctx = placed.ctx
	} else {
		var cancelLaunch context.CancelFunc
		ctx, cancelLaunch = context.WithTimeout(base, syncLaunchLimit)
		defer cancelLaunch()
	}
	// started says that the job exists, or a held one has been taken up: the launch limit is over.
	started := false
	defer func() {
		if err != nil && !started && ctx.Err() != nil {
			err = fmt.Errorf("the launch did not finish within %s, so nothing was started: %w", syncLaunchLimit, err)
		}
	}()
	reserved := store.takeSlot(spec.Sync.Slot, spec.Machine)
	defer func() {
		// Also after a job that was kept: it holds the place from store.add on.
		if reserved != nil && err != nil {
			reserved.release()
		}
	}()
	// Only the user's private entry turns a repository on, and nothing is read or asked before it does.
	var hello *hostHello
	var held *heldLaunch
	var down []hostDownInfo
	if placed != nil {
		hello, held, down = placed.hello, placed.held, placed.down
	} else {
		var commonDir string
		if release != nil {
			commonDir = release.snapshot().CommonDir
		} else if commonDir, err = repoCommonDir(ctx, cwd); err != nil {
			return nil, err
		}
		if err := repoEnabled(commonDir); err != nil {
			return nil, err
		}
		session := sessionKey(spec.Caller, spec.RootSessionID)
		if spec.canAnswer() && store.skips().has(session, spec.Machine) {
			if release != nil {
				return nil, errStillWaiting
			}
			return nil, fmt.Errorf("%s is skipped for this session, since it did not answer earlier; nothing was started", spec.Machine)
		}
		if hello, err = probeHost(ctx, spec.Machine, remote); err != nil {
			var unreachable *hostUnreachable
			if release != nil || !spec.canAnswer() || !errors.As(err, &unreachable) {
				return nil, err
			}
			info := hostDownInfo{Machine: spec.Machine, Reason: hostText(err.Error()), Via: hostVia(ctx, remote)}
			if spec.HostDown == hostDownSkip {
				if saveErr := store.skips().set(session, spec.Machine, true); saveErr != nil {
					log.Printf("the skip of %s could not be saved: %v", spec.Machine, saveErr)
				}
				return nil, fmt.Errorf("%w. %s is skipped for this session from now on", err, spec.Machine)
			}
			down = []hostDownInfo{info}
			held = &heldLaunch{Hosts: []string{spec.Machine}, Down: down}
		}
	}
	hub, err := hubID()
	if err != nil {
		return nil, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	agent := spec.Sync.agent
	if held == nil && agent != nil && !slices.Contains(hello.Features, "agent") {
		return nil, oldLauncher(spec.Machine, remote)
	}
	// Before anything of the repository is read: a host that cannot run the model gets no snapshot.
	// A held job's host is asked when it answers.
	var access *modelAccess
	var lease *gatewayLease
	var modelWarnings []string
	if held == nil {
		if access, lease, modelWarnings, err = chooseModelAccess(ctx, remote, spec.Machine, job.ID, want); err != nil {
			return nil, err
		}
	} else {
		hello = &hostHello{}
	}
	defer func() {
		if !started && lease != nil {
			hubGateway().Revoke(job.ID)
		}
	}()
	var snap *repoSnapshot
	if placed != nil {
		snap = placed.snap
	} else if release != nil {
		snap = release.snapshot()
	} else if snap, err = takeSnapshot(ctx, cwd, job.ID, spec.Sync.From == "commit"); err != nil {
		return nil, err
	}
	defer snap.discard()
	if commit := spec.Sync.commit; commit != "" {
		snap.Head, snap.Base, snap.Branch = commit, commit, ""
	}
	config, err := loadRepoConfig(ctx, snap, hello.Platform)
	if err == nil {
		err = checkSnapshotSafe(ctx, snap, config, spec.Sync.AllowLarge)
	}
	if err != nil {
		return nil, err
	}
	logFile, err := os.OpenFile(job.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	logFile.Close()

	if spec.Sync.Land == landApply && config.Land == "branch" {
		return nil, fmt.Errorf(`"land" is "branch" for this repository, so no work may be written into the folder; nothing was started`)
	}
	land := spec.Sync.Land
	if config.Land == "branch" {
		land = config.Land
	}
	var kept *jobAgent
	// The snapshot's warnings are about files here; the others name the host.
	var warnings []hostNote
	for _, text := range snap.Warnings {
		warnings = append(warnings, hostNote{Text: text})
	}
	for _, text := range modelWarnings {
		warnings = append(warnings, hostNote{spec.Machine, text})
	}
	if agent != nil {
		if kept, err = saveAgent(agent, job.ID); err != nil {
			return nil, err
		}
		for _, text := range agentWarnings(agent, spec.Machine, hello.Omp) {
			warnings = append(warnings, hostNote{spec.Machine, text})
		}
	}

	prepareCtx, cancel := context.WithCancel(context.Background())
	launched := make(chan struct{})
	job.CWD = ""
	job.Sync = &jobSync{
		From: spec.Sync.From, Phase: syncPreparing,
		Root: snap.Root, CommonDir: snap.CommonDir, Subdir: snap.Subdir, Branch: snap.Branch, Head: snap.Head, Base: snap.Base,
		RepoKey: syncRepoKey(hub, snap.CommonDir), CheckoutID: job.ID,
		Setup: config.Setup, Check: config.Check, Platform: hello.Platform, EnvFile: config.EnvFile, HostCopy: config.HostCopies[spec.Machine],
		Proposal: spec.Sync.propose,
		Land:     land,
		Attached: spec.Sync.Attached,
		Warnings: warnings,
		Agent:    kept,
		Access:   access,
		PickID:   ompTakesSessionID(hello.Omp),
		cancel:   cancel, launched: launched,
	}
	job.reportAccessModel(access)
	spec.lease = lease
	if release != nil {
		started = true
		return release.job, store.startReleased(spec, job, remote)
	}
	job.hostDown = down
	if held != nil {
		asked := *spec.asked
		// An omp host takes none, so there are none to keep.
		asked.Options = nil
		held.Spec, held.Agent = asked, asked.Sync.agent
		// Until a host answers the job shows what was asked, not one host's rules.
		job.Tools, job.ModelRules = asked.Tools, asked.InheritedModelRules
		job.Sync.Phase, job.Sync.Held = syncWaiting, held
	}
	job.captureDone = make(chan struct{})
	if limit > 0 {
		job.Deadline = job.StartTime.Add(limit)
	}
	if placed != nil {
		if held == nil {
			job.Sync.Placement = &placed.chosen
			// Before the job is counted, so that no other choice counts it twice.
			placed.slot.attach(job.ID)
		}
		spec.placed = nil
	}
	if reserved != nil {
		reserved.attach(job.ID)
	}
	store.add(job)
	job.mu.Lock()
	store.armDeadlineLocked(job)
	job.mu.Unlock()

	started = true
	if job.Sync.Attached {
		store.endUnread(job)
	}
	// The ref is written only once a record names the job, so a killed hub leaves none behind.
	if err := snap.keep(context.Background()); err != nil {
		close(launched)
		store.settlePrepare(job, fmt.Errorf("the snapshot could not be stored: %w", err))
		return job, nil
	}
	if held != nil {
		close(launched)
		cancel()
		store.holdSync(job)
		return job, nil
	}
	goSync(func() { store.prepareSync(prepareCtx, job, spec, remote, launched) })
	return job, nil
}

// reportAccessModel makes a job name the model this machine resolved for it, until omp names its own.
func (j *Job) reportAccessModel(access *modelAccess) {
	if access != nil {
		j.Model = modelBase(access.Model)
		j.ModelResolved = j.Model
	}
}

// continueSyncLater answers for a continuation at once and starts its omp afterwards. The checkout
// is already on the host, so the job is preparing until omp gets its launch line.
func continueSyncLater(spec jobSpec, job *Job, limit time.Duration) (*Job, error) {
	store := globalStore
	logFile, err := os.OpenFile(job.LogPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	logFile.Close()

	ctx, cancel := context.WithCancel(context.Background())
	launched := make(chan struct{})
	job.Sync = spec.Sync.prior.next()
	job.Sync.Phase, job.Sync.cancel, job.Sync.launched = syncPreparing, cancel, launched
	job.reportAccessModel(job.Sync.Access)
	job.captureDone = make(chan struct{})
	if limit > 0 {
		job.Deadline = job.StartTime.Add(limit)
	}
	store.add(job)
	job.mu.Lock()
	store.armDeadlineLocked(job)
	job.mu.Unlock()

	spec.attach = &workerAttach{job: job, logPath: job.LogPath}
	spec.ctx = ctx
	goSync(func() {
		defer close(launched)
		store.settlePrepare(job, store.startPrepared(ctx, job, spec))
	})
	return job, nil
}

// beginLaunch records, right before a launch line is written to an omp of an existing job, what a
// restart needs to know of it. For a first start it also ends the preparing.
func (s *JobStore) beginLaunch(attach *workerAttach, launchID, prompt string) error {
	j := attach.job
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil {
		j.mu.Unlock()
		return fmt.Errorf("job %s ended before omp started", j.ID)
	}
	j.Sync.LaunchID, j.Sync.Unsent = launchID, prompt
	// Only a launch that takes a cut off turn up again goes on with it: a quota resume, or a reconnect
	// that does not give the task anew. Any other starts a turn of the task, whether or not omp's frame
	// of its prompt is heard.
	if attach.attempt == 0 && (!attach.reconnect || attach.retold) {
		j.TurnAdded = false
	}
	if !attach.reconnect && attach.attempt == 0 && (j.Sync.Phase == syncPreparing || j.Sync.Phase == syncSetup) {
		j.Sync.Phase = syncWorking
	}
	j.mu.Unlock()
	return s.save(j)
}

func (s *JobStore) prepareSync(ctx context.Context, j *Job, spec jobSpec, remote *remoteMachine, launched chan struct{}) {
	defer close(launched)
	s.settlePrepare(j, s.sendAndStart(ctx, j, spec, remote))
}

// settlePrepare ends a job whose start failed, and drops what one that ended early left behind.
func (s *JobStore) settlePrepare(j *Job, err error) {
	j.mu.Lock()
	// A start that fails as the hub stops, say for its closed gateway, is no failure of the job: the next
	// start judges it, and ends one that is not held as interrupted while preparing.
	if err != nil && !claimsNothing() && j.Status == "running" && j.Sync.Pending == nil {
		j.pinHostReportLocked(fmt.Sprintf("The synced job could not start on %s: %s", j.Machine, sanitizeSecretString(err.Error())))
		log.Printf("job %s: %s", j.ID, j.Report)
		s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: -1})
	}
	discard := j.Sync.Discard
	// A job that ended without a checkout cannot be continued.
	unused := j.Status != "running" && j.Sync.Checkout == "" && j.Sync.Agent != nil
	checkoutID := j.Sync.CheckoutID
	j.mu.Unlock()
	if unused {
		dropAgentPrompt(checkoutID)
	}
	if discard {
		s.discardSync(j)
	}
}

// sendAndStart returns nil without starting omp when the job ended meanwhile.
func (s *JobStore) sendAndStart(ctx context.Context, j *Job, spec jobSpec, remote *remoteMachine) error {
	j.mu.RLock()
	id, root, base, repoKey, branch, subdir := j.ID, j.Sync.Root, j.Sync.Base, j.Sync.RepoKey, j.Sync.Branch, j.Sync.Subdir
	logPath := j.LogPath
	hostCopy := j.Sync.HostCopy
	j.mu.RUnlock()

	hub, err := hubID()
	if err != nil {
		return err
	}
	var checkout *hostCheckout
	err = waitWhileBusy(ctx, syncCollectLimit, func() error {
		// The launch has already scanned what it sends.
		return sendCommit(ctx, remote, root, repoKey, id, base, nil, func(bundle func(io.Writer) error) (err error) {
			if err = s.noteSending(j); err != nil {
				return err
			}
			checkout, err = hostSyncReceive(ctx, remote, syncReceive{RepoKey: repoKey, JobID: id, HubID: hub, Base: base, Branch: branch, Subdir: subdir, HostCopy: hostCopy}, bundle)
			return err
		})
	})
	if err != nil {
		return err
	}

	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil {
		j.mu.Unlock()
		return nil
	}
	setup := j.Sync.Setup != "" || j.Sync.EnvFile != ""
	j.Sync.Checkout, j.Sync.Kind = checkout.Checkout, checkout.Kind
	if setup {
		// Its command runs on the host until the host's answer says otherwise, also across a restart.
		j.Sync.Phase, j.Sync.HostLive = syncSetup, true
	}
	j.Sync.addWarningsLocked(j.Machine, checkout.Warnings...)
	j.CWD = checkout.CWD
	j.mu.Unlock()
	// Saved before anything runs: a restart from here on collects the checkout.
	if err := s.save(j); err != nil {
		return err
	}
	if setup {
		if err := s.runSetup(ctx, j, remote, hub); err != nil {
			return err
		}
		j.mu.RLock()
		ended := j.Status != "running" || j.Sync.Pending != nil
		j.mu.RUnlock()
		if ended {
			return nil
		}
	}
	spec.CWD = checkout.CWD
	spec.attach = &workerAttach{job: j, logPath: logPath}
	spec.ctx = ctx
	return s.startPrepared(ctx, j, spec)
}

// noteSending records, before a held job's files leave, that its host may hold them.
func (s *JobStore) noteSending(j *Job) error {
	j.mu.Lock()
	held := j.Sync.Held
	if held == nil || held.Sent {
		j.mu.Unlock()
		return nil
	}
	held.Sent = true
	j.mu.Unlock()
	return s.save(j)
}

// startPrepared starts the first omp of a job, again when the host was away or busy for a moment:
// the checkout is there and setup has run.
func (s *JobStore) startPrepared(ctx context.Context, j *Job, spec jobSpec) error {
	delay := syncRetryDelay
	for retries := 0; ; retries++ {
		_, err := startJob(spec)
		if err == nil || !hostMayAnswerLater(err) || retries == maxSetupRetries {
			return err
		}
		j.mu.RLock()
		ended := j.Status != "running" || j.Sync.Pending != nil
		j.mu.RUnlock()
		if ended {
			return err
		}
		log.Printf("job %s: omp could not be started, trying again: %v", j.ID, err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay = min(delay*2, syncRetryDelayMax)
	}
}

func (s *JobStore) claimPreparedWorker(j *Job, _, pid int, tools []string, rules []modelRule) (bool, error) {
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil || j.Sync.Phase != syncWorking {
		j.mu.Unlock()
		return false, fmt.Errorf("job %s ended while omp started", j.ID)
	}
	j.PID, j.Tools = pid, tools
	j.ModelRules = mergeModelRules(j.ModelRules, rules)
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		return true, fmt.Errorf("persisting the worker failed: %w", err)
	}
	return true, nil
}

// recordSyncEndLocked is the only way a synced job stops being running. The first end wins, except
// that a cancel replaces one that is not final yet. It reports whether this was the first; a job
// still preparing is final at once, since nothing ran.
func (s *JobStore) recordSyncEndLocked(j *Job, end syncEnd) bool {
	st := j.Sync
	if j.Status != "running" {
		return false
	}
	if st.Pending != nil {
		if end.Status == "canceled" {
			*st.Pending = end
		}
		return false
	}
	if j.EndTime.IsZero() {
		j.EndTime = time.Now()
	}
	j.endQuotaWaitLocked()
	if j.deadlineTimer != nil {
		j.deadlineTimer.Stop()
		j.deadlineTimer = nil
	}
	preparing := st.Phase == syncPreparing || st.Phase == syncWaiting
	// No omp of this checkout's first job was started, so the id the hub picked names no session.
	if (preparing || st.Phase == syncSetup) && st.CheckoutID == j.ID {
		j.SessionID, st.Unstarted = "", true
	}
	// Ends a transfer, a setup command, a reconnect, or an omp start waiting for the gateway.
	if st.cancel != nil {
		st.cancel()
	}
	// No omp runs in these phases: nothing else closes the capture.
	if preparing || st.Phase == syncSetup || st.Phase == syncReconnecting {
		j.finishCaptureLocked()
	}
	// The first end is that of the author's turn: a later cancel does not undo a finished repair.
	if r := st.Repair; r != nil {
		turn, good := *r, end.Status == "done"
		// What the turn said answers the repair and is read now, once: a follow-up's too, and also
		// when the repair was collected before or never reached the checkout.
		if good {
			turn.confirm(turn.keptAsGiven(j.saidLocked().shown()))
		}
		if turn.Open {
			turn.Done = good
			// What the job said before its repair comes back where nothing replaced it.
			if good && turn.Job == j.ID {
				j.setSaidLocked(j.saidLocked().or(turn.Said))
			}
		}
		st.Repair = &turn
	}
	st.Pending, st.Phase = &end, syncCollecting
	goSync(func() { s.teamEnded(j) })
	if preparing {
		// A continuation's checkout holds the work of the jobs before it.
		st.Discard = st.CheckoutID == j.ID
		j.settleSyncLocked()
	}
	return true
}

func (s *JobStore) endSyncLocked(j *Job, end syncEnd) {
	if !s.recordSyncEndLocked(j, end) {
		return
	}
	if j.Sync.Pending != nil {
		goSync(func() { s.finishSync(j) })
	} else {
		goSync(func() { s.publishSync(j) })
	}
}

// syncExitedLocked takes over a synced job whose ssh process exited. A lost connection is
// reconnected; any other exit without a finished turn is never a success.
func (s *JobStore) syncExitedLocked(j *Job, exitErr error, startupFailure string) {
	if j.Status != "running" {
		return
	}
	dropped := j.Sync.dropCause
	j.Sync.dropCause = ""
	// A connection that did not end by itself says nothing about the host's omp.
	if connectionLost(exitErr) && exitErr != nil || dropped != "" {
		j.Sync.HostLive = true
	}
	if j.Sync.Pending != nil {
		return
	}
	var exit *exec.ExitError
	errors.As(exitErr, &exit)
	if exit != nil && exit.ExitCode() == launcherBusyExit {
		// The launcher started no omp: the launch is tried again, until the host has been busy too long.
		if j.Sync.busySince.IsZero() {
			j.Sync.busySince = time.Now()
		}
		if time.Since(j.Sync.busySince) < reconnectLimit() {
			j.Sync.Resumes = max(j.Sync.Resumes-1, 0)
			s.loseConnectionLocked(j, fmt.Sprintf("the checkout on %s is busy", j.Machine))
			return
		}
		startupFailure = fmt.Sprintf("The checkout on %s stayed busy for %s, so omp could not be started there.", j.Machine, reconnectLimit())
	} else if j.CaptureError == "" && (connectionLost(exitErr) || dropped != "") {
		if j.rpc != nil {
			reset, cause := j.rpc.quotaWait()
			if j.pauseForQuotaLocked(reset, cause, time.Now()) {
				j.Sync.HostLive = true
				s.releasePausedWorkerLocked(j)
				return
			}
		}
		why := "it closed before the agent finished"
		if exit != nil {
			why = exitErr.Error()
			// ssh answers 255 for itself, and says why in its last line.
			if exit.ExitCode() == 255 {
				said := stderrTail(j.LogPath+".stderr", hostMessageLimit)
				why = firstNonEmpty(said[strings.LastIndexByte(said, '\n')+1:], why)
			}
		}
		s.loseConnectionLocked(j, hostText(fmt.Sprintf("the connection to %s was lost: %s", j.Machine, firstNonEmpty(dropped, why))))
		return
	}
	end := syncEnd{Status: "error", ExitCode: -1}
	if exitErr != nil {
		if exit != nil {
			end.ExitCode = exit.ExitCode()
		}
		if j.Report == "" && startupFailure != "" {
			j.hostReportLocked(startupFailure)
		}
	}
	s.endSyncLocked(j, end)
}

// gatewayMoved ends the connection of a job whose ssh forwards to a gateway port that was given up.
// The reconnect that follows gets a lease on the new one.
func (s *JobStore) gatewayMoved(jobID string) {
	j := s.get(jobID)
	if j == nil {
		return
	}
	j.mu.Lock()
	st := j.Sync
	if st == nil || j.Status != "running" || st.Pending != nil || st.Phase == syncReconnecting || st.dropCause != "" || j.monitorDone == nil || j.cancelFn == nil {
		j.mu.Unlock()
		return
	}
	st.dropCause = "the model gateway on this machine had to move to another port"
	pid, cancel := j.PID, j.cancelFn
	j.mu.Unlock()
	stopProcessGroup(pid)
	cancel()
}

func (j *Job) settleSyncLocked() {
	j.endRepairLocked()
	end := j.Sync.Pending
	j.Status, j.ExitCode = end.Status, end.ExitCode
	if end.TerminationReason != "" {
		j.TerminationReason = end.TerminationReason
	}
	j.Sync.Pending, j.Sync.Phase = nil, ""
	// While the store loads there is no gateway yet; pruneModelGateway drops the access afterwards.
	if j.Sync.Access.throughGateway() && !j.Sync.loading {
		// Outside the job's lock: the gateway asks jobs for their status under its own.
		id := j.ID
		goSync(func() { hubGateway().Revoke(id) })
	}
}

// publishSync runs once, after the status turned final.
func (s *JobStore) publishSync(j *Job) {
	j.refreshSessionMetadata()
	s.save(j)
	j.mu.RLock()
	propose := j.proposalPendingLocked()
	j.mu.RUnlock()
	if propose {
		goSync(func() { s.decideProposal(j) })
	}
	armCompletionNotification(j)
	if globalSchedules != nil {
		globalSchedules.onJobTerminal(j.ID)
	}
	compressCaptureLogged(s, j)
}

func (s *JobStore) finishSync(j *Job) {
	s.save(j)
	s.stopSyncAgent(j)
	s.collectSync(j)
}

func (s *JobStore) stopSyncAgent(j *Job) {
	j.mu.RLock()
	launched := j.Sync.launched
	j.mu.RUnlock()
	if launched != nil {
		<-launched
	}

	j.mu.RLock()
	if j.Status != "running" {
		j.mu.RUnlock()
		return
	}
	child, cancelFn, pid, monitor := j.rpc, j.cancelFn, j.PID, j.monitorDone
	abort := j.Sync.Pending != nil && j.Sync.Pending.Status != "done"
	j.mu.RUnlock()

	grace := syncStopGrace
	if child != nil {
		if abort {
			_, _ = child.command(map[string]any{"type": "abort"}, deadlineGrace, false)
			grace = deadlineGrace
		}
		child.close()
	}
	if monitor != nil {
		select {
		case <-monitor:
			return
		case <-time.After(grace):
		}
		// Killing ssh does not end the omp it started.
		j.mu.Lock()
		j.Sync.HostLive = true
		j.mu.Unlock()
	}
	stopProcessGroup(pid)
	if cancelFn != nil {
		cancelFn()
	}
	if monitor != nil {
		select {
		case <-monitor:
		case <-time.After(deadlineGrace):
		}
	}
}

func stopProcessGroup(pid int) {
	if !isProcessAlive(pid) {
		return
	}
	terminateProcessGroup(pid)
	for range int(deadlineGrace / (100 * time.Millisecond)) {
		if !isProcessAlive(pid) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	killProcessGroup(pid)
}

type syncResult struct {
	commit, branch, setup string
	changed, aside, built bool
	extras                int
	warnings, unfinished  []string
}

func (s *JobStore) collectSync(j *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), syncCollectLimit)
	defer cancel()
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending == nil {
		j.mu.Unlock()
		return
	}
	j.Sync.cancel = cancel
	machine, st := j.Machine, j.Sync.copyLocked()
	j.mu.Unlock()

	var result syncResult
	err := retryHost(ctx, j.ID, "collecting the work", func() (err error) {
		result, err = collectOnce(ctx, j, machine, &st)
		return err
	})

	j.mu.Lock()
	if result.branch != "" {
		j.Sync.Result, j.Sync.ResultBranch = result.commit, result.branch
	}
	if err == nil {
		j.closeRepairLocked(result.built)
		changed := result.changed || result.aside
		j.Sync.Changed, j.Sync.Extras = &changed, result.extras
		j.Sync.addWarningsLocked(machine, result.warnings...)
		j.Sync.SetupBase, j.Sync.Unfinished = result.setup, result.unfinished
	}
	if j.Status != "running" || j.Sync.Pending == nil {
		// A second cancel already published the job. Say where the work is if it arrived anyway.
		if err == nil {
			j.Sync.Error = hostNote{}
			j.collectedLateLocked()
		}
		j.mu.Unlock()
		s.save(j)
		if err == nil {
			s.noticeLateWork(j)
		}
		return
	}
	if err != nil {
		j.Sync.Error = hostNote{machine, fmt.Sprintf("The work could not be collected: %s. It is still on %s in %s.", sanitizeSecretString(err.Error()), machine, st.Checkout)}
		log.Printf("job %s: %s", j.ID, j.Sync.Error.Text)
	} else if j.Sync.Pending.Status == "done" && j.Sync.Land != "branch" {
		if result.changed {
			land := s.startLandingLocked(j)
			j.mu.Unlock()
			s.save(j)
			land()
			return
		}
		// After a repair the landing that asked for it says what happened.
		if j.Sync.Landing == nil {
			j.Sync.Landing = &landState{State: landWaiting, Reason: hostNote{machine, "the job changed nothing"}}
		}
	}
	j.settleSyncLocked()
	j.mu.Unlock()
	s.publishSync(j)
}

func collectOnce(ctx context.Context, j *Job, machine string, st *jobSync) (syncResult, error) {
	var result syncResult
	aside := st.setsAside(j.ID)
	target, err := syncTarget(machine)
	if err != nil {
		return result, err
	}
	if st.HostLive {
		if err := stopHostAgent(ctx, target, st.CheckoutID, ""); err != nil {
			return result, err
		}
		st.HostLive = false
		j.mu.Lock()
		j.Sync.HostLive = false
		j.mu.Unlock()
	}
	forgetUnsavedSession(ctx, j, target, st)
	root := st.gitRoot()
	var branch string
	collected, err := hostSyncCollect(ctx, target, st.RepoKey, st.CheckoutID, st.Base, func(found hostCollected, bundle io.Reader) (err error) {
		if aside {
			found, _ = setAside(found, st.Result)
		}
		branch, err = readCollected(ctx, root, j.ID, found, bundle)
		return err
	})
	if err != nil {
		return result, err
	}
	if aside {
		collected, aside = setAside(collected, st.Result)
	}
	if collected.Changed && isObjectID(collected.SetupBase) {
		if _, err := gitOutput(ctx, root, nil, "update-ref", jobRef(j.ID, "setup"), collected.SetupBase); err != nil {
			return result, err
		}
	}
	// With no extras and no new result nothing was fetched; an earlier collection may have left some.
	if len(collected.Extras) == 0 && branch == "" {
		if err := pruneExtras(ctx, root, j.ID, 0); err != nil {
			return result, err
		}
	}
	if collected.Changed && branch == "" {
		if branch, err = setResult(ctx, root, j.ID, collected.Commit); err != nil {
			return result, err
		}
	}
	built, err := st.Repair.buildsOn(ctx, root, collected.Commit)
	if err != nil {
		return result, err
	}
	return syncResult{built: built, aside: aside, commit: collected.Commit, branch: branch, setup: collected.SetupBase, changed: collected.Changed, extras: len(collected.Extras), warnings: collected.Warnings, unfinished: collected.Unfinished}, nil
}

// readCollected fetches what a collection's bundle holds, and returns the branch it made for the result.
func readCollected(ctx context.Context, root, jobID string, found hostCollected, bundle io.Reader) (string, error) {
	commit := ""
	if found.Changed {
		have, err := gitCommit(ctx, root, found.Commit)
		if err != nil {
			return "", err
		}
		// After a reset below the snapshot or the setup commit the repository has the result already.
		if have == "" {
			commit = found.Commit
		}
	}
	// The setup commit may be in the bundle only, and no fetched ref need reach it: unbundling takes
	// everything.
	if found.SetupBase != "" {
		have, err := gitCommit(ctx, root, found.SetupBase)
		if err != nil {
			return "", err
		}
		if have == "" {
			// The stream can be read once, and fetchResult may need it too.
			held, err := os.CreateTemp("", "omp-sync-setup-*.bundle")
			if err != nil {
				return "", err
			}
			defer os.Remove(held.Name())
			defer held.Close()
			if err := runGit(ctx, root, nil, io.TeeReader(bundle, held), nil, "bundle", "unbundle", "-"); err != nil {
				return "", err
			}
			if _, err := held.Seek(0, io.SeekStart); err != nil {
				return "", err
			}
			bundle = held
		}
		if commit == "" && len(found.Extras) == 0 {
			return "", nil
		}
	}
	return fetchResult(ctx, root, jobID, commit, found.Extras, bundle)
}

// forgetUnsavedSession drops the id of a first job that did not end well when its omp saved no
// session under it, so nobody is offered to continue one.
func forgetUnsavedSession(ctx context.Context, j *Job, target *remoteMachine, st *jobSync) {
	j.mu.RLock()
	sessionID, first := j.SessionID, st.CheckoutID == j.ID
	done := st.Pending != nil && st.Pending.Status == "done"
	j.mu.RUnlock()
	if !first || done || !st.PickID || sessionID == "" {
		return
	}
	run, err := hostJobState(ctx, target, st.CheckoutID, sessionID)
	if err == nil && run.Saved != nil && !*run.Saved {
		j.mu.Lock()
		j.SessionID = ""
		j.mu.Unlock()
	}
}

func (s *JobStore) discardSync(j *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	j.mu.RLock()
	id, machine, root := j.ID, j.Machine, j.Sync.Root
	// A held job never sent anything to a host.
	sent := j.Sync.Held == nil || j.Sync.Held.Sent
	hasAgent := j.Sync.Agent != nil
	j.mu.RUnlock()
	if hasAgent {
		dropAgentPrompt(id)
	}
	if err := dropSnapshot(ctx, root, id); err != nil {
		log.Printf("job %s: the snapshot refs could not be removed: %v", id, err)
	}
	var target *remoteMachine
	var err error
	if sent {
		target, err = resolveRemoteMachine(machine)
	}
	if err == nil && target != nil {
		err = waitWhileBusy(ctx, time.Minute, func() error { return s.removeFromHost(ctx, target, id) })
	}
	if err != nil {
		log.Printf("job %s: the unused checkout could not be removed from %s: %v", id, machine, err)
	}
	j.mu.Lock()
	j.Sync.Discard = false
	j.mu.Unlock()
	s.save(j)
}

// cancelSyncJob answers without waiting for the collection. A second cancel gives the collection up.
func (s *JobStore) cancelSyncJob(j *Job) (map[string]any, bool) {
	j.mu.Lock()
	if j.Sync == nil || j.Status != "running" {
		j.mu.Unlock()
		return nil, false
	}
	pid := j.PID
	landingNow := j.Sync.Phase == syncLanding
	if landingNow && j.Sync.Landing.moving {
		j.Sync.Landing.cancelAsked = true
		where := "on " + j.Sync.Branch
		if j.Sync.Land == landApply {
			where = "into " + j.Sync.Root
		}
		resp := map[string]any{
			"job_id": j.ID, "id": j.ID, "status": j.Status, "canceled": false, "phase": syncLanding,
			"reason": fmt.Sprintf("too late to cancel: the work is being put %s right now. If that fails, it waits on %s.", where, j.Sync.ResultBranch),
		}
		j.mu.Unlock()
		return resp, true
	}
	if pending := j.Sync.Pending; pending != nil && pending.Status == "canceled" {
		if landingNow {
			j.Sync.Landing.State, j.Sync.Landing.Reason = landWaiting, hostNote{j.Machine, landCanceledBy}
		} else {
			j.Sync.Error = hostNote{j.Machine, fmt.Sprintf("Canceled again before the work was collected. It is still on %s in %s.", j.Machine, j.Sync.Checkout)}
		}
		cancel, child, monitor := j.Sync.cancel, j.rpc, j.monitorDone
		live, machine, checkoutID, launchID := j.Sync.HostLive, j.Machine, j.Sync.CheckoutID, j.Sync.LaunchID
		// A monitor that still waits for ssh has not seen the host end anything.
		if monitor != nil {
			select {
			case <-monitor:
			default:
				live = true
			}
		}
		j.Sync.HostLive = live
		j.settleSyncLocked()
		j.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if live {
			// The canceled collection may not have stopped the host's omp.
			goSync(func() {
				ctx, done := context.WithTimeout(context.Background(), time.Minute)
				defer done()
				target, err := syncTarget(machine)
				if err == nil {
					err = stopHostAgent(ctx, target, checkoutID, launchID)
				}
				if err != nil {
					log.Printf("job %s: omp may still be running on %s: %v", j.ID, machine, err)
					return
				}
				j.mu.Lock()
				j.Sync.HostLive = false
				j.mu.Unlock()
				s.save(j)
			})
		}
		if child != nil {
			child.close()
		}
		if monitor != nil {
			stopProcessGroup(pid)
		}
		goSync(func() { s.publishSync(j) })
		j.mu.Lock()
	} else {
		s.endSyncLocked(j, syncEnd{Status: "canceled", ExitCode: -1})
		// A landing has no agent to stop: its command and its wait in line end here.
		if landingNow {
			j.Sync.cancel()
		}
	}
	resp := map[string]any{
		"job_id":     j.ID,
		"id":         j.ID,
		"status":     j.Status,
		"canceled":   true,
		"pid":        pid,
		"session_id": j.SessionID,
	}
	if phase := j.phaseLocked(); phase != "" {
		resp["phase"] = phase
	}
	j.mu.Unlock()
	s.save(j)
	return resp, true
}

// recoverSync runs while the store loads, so it must not reach the host.
func (s *JobStore) recoverSync(j *Job) {
	j.mu.Lock()
	phase := j.phaseLocked()
	if j.Sync != nil {
		// A saved process id can be another process's after a reboot, and HostLive covers the host.
		j.PID = 0
	}
	if j.Status == "running" && (phase == syncWorking || phase == syncReconnecting || phase == syncCollecting) {
		// This hub did not see how the connection ended.
		j.Sync.HostLive = true
	}
	if j.Status != "running" || phase != syncPreparing && phase != syncSetup {
		j.mu.Unlock()
		return
	}
	// A held job whose omp never ran waits again.
	if j.Sync.Held != nil {
		j.mu.Unlock()
		s.waitAgain(j)
		return
	}
	j.Report = "The Supervisor restarted while this job was preparing, so nothing ran. Start it again."
	if phase == syncSetup {
		j.Report = "The Supervisor restarted during setup, so omp never ran. What setup changed is collected; start a new run."
	}
	j.Sync.loading = true
	s.recordSyncEndLocked(j, syncEnd{Status: "error", ExitCode: -1})
	j.Sync.loading = false
	j.mu.Unlock()
	s.save(j)
}

// resumeSyncJobs takes up what a restart interrupted. It runs once the other stores are open, and
// before anything can start a landing.
func (s *JobStore) resumeSyncJobs() {
	s.mu.RLock()
	var jobs []*Job
	for _, j := range s.jobs {
		if j.Sync != nil {
			jobs = append(jobs, j)
		}
	}
	s.mu.RUnlock()

	// No landing runs yet. Landings are taken up first, so that each holds its place in line before
	// a job that is still collecting can ask for one.
	ctx, cancel := context.WithTimeout(context.Background(), landCleanupLimit)
	defer cancel()
	if err := cleanLandingWorktrees(ctx, landDir()); err != nil {
		log.Printf("what an interrupted landing left could not all be removed: %v", err)
	}
	slices.SortFunc(jobs, func(a, b *Job) int { return a.EndTime.Compare(b.EndTime) })
	jobs = slices.DeleteFunc(jobs, func(j *Job) bool {
		j.mu.RLock()
		landingNow := j.Status == "running" && j.Sync.Pending != nil && j.Sync.Phase == syncLanding
		j.mu.RUnlock()
		if landingNow {
			s.recoverLanding(j)
		}
		return landingNow
	})
	for _, j := range jobs {
		j.mu.Lock()
		if j.Status == "running" && j.Sync.Attached && !j.Sync.Unread {
			s.endUnread(j)
		}
		if j.proposalPendingLocked() {
			goSync(func() { s.decideProposal(j) })
		}
		switch {
		case j.Sync.Discard:
			goSync(func() { s.discardSync(j) })
		case j.Status != "running":
		case j.Sync.Pending != nil:
			goSync(func() { s.finishSync(j) })
		case j.Sync.Phase == syncWaiting:
			s.armDeadlineLocked(j)
			goSync(func() { s.holdSync(j) })
		default:
			s.armDeadlineLocked(j)
			if !j.quotaPausedLocked() {
				s.loseConnectionLocked(j, "the Supervisor restarted")
			}
		}
		j.mu.Unlock()
	}
	s.teamResume()
}
