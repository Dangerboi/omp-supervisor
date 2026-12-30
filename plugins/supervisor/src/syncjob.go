package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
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

	syncRetryDelayMax = 30 * time.Second
	syncStopGrace     = 10 * time.Second
)

var (
	syncCollectLimit = 5 * time.Minute
	// syncLaunchLimit is all `run` spends on a synced job before it answers. Below the plugin's 10 minutes
	// with room for what ctx does not reach: the destination's model policy and this machine's omp.
	syncLaunchLimit = 8 * time.Minute
	syncRetryDelay  = time.Second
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
	Phase string `json:"phase,omitempty"`
	// Pending is how the agent's run ended, until the work is back and the job's status says so.
	Pending *syncEnd `json:"pending,omitempty"`
	// Held is set on a job that had to wait for a host.
	Held *heldLaunch `json:"held,omitempty"`
	// Placement is how the host was chosen; a continuation makes no choice and has none.
	Placement *placement `json:"placement,omitempty"`
	syncPlan
	syncRun
	syncLink
	syncOutcome
	syncMerge
	syncMail
	syncDisposal
}

// syncPlan is what the launch decided. A continuation takes it whole.
type syncPlan struct {
	From      string `json:"from"`
	Root      string `json:"root"`
	CommonDir string `json:"common_dir"`
	Subdir    string `json:"subdir,omitempty"`
	Branch    string `json:"branch,omitempty"`
	Head      string `json:"head,omitempty"`
	Base      string `json:"base"`
	RepoKey   string `json:"repo_key"`
	// CheckoutID is the job the host filed the checkout under: a continuation keeps the first job's.
	CheckoutID string `json:"checkout_id"`
	Checkout   string `json:"checkout,omitempty"`
	Kind       string `json:"kind,omitempty"`
	HostCopy   string `json:"host_copy,omitempty"`
	// The commands and env file the launch chose, which a later check runs too.
	Setup    string    `json:"setup,omitempty"`
	Check    string    `json:"check,omitempty"`
	Platform string    `json:"platform,omitempty"`
	EnvFile  string    `json:"env_file,omitempty"`
	Agent    *jobAgent `json:"agent,omitempty"`
	// Access is what the job's models run on.
	Access *modelAccess `json:"access,omitempty"`
	// PickID marks a host whose omp takes a session id the hub picks, as its hello said.
	PickID bool `json:"pick_id,omitempty"`
	// Land is "branch" for work that must wait on its branch, "apply" for work that is written into
	// the folder instead.
	Land string `json:"land,omitempty"`
}

// syncRun is the current launch and the background step that works for the job.
type syncRun struct {
	// LaunchID names the last launch line written for the job.
	LaunchID string `json:"launch_id,omitempty"`
	// Unsent is the prompt of that launch, without the hub's prefix, until omp has it in the session.
	Unsent string `json:"unsent,omitempty"`
	// Resume is the session the current omp was asked for; another id in its state means it forked.
	Resume string `json:"resume,omitempty"`
	// Resumes counts the resumes since the agent last finished a tool step.
	Resumes  int `json:"resumes,omitempty"`
	cancel   context.CancelFunc
	launched chan struct{}
	// dropCause says why the hub itself ended the connection to the running omp.
	dropCause string
	// busySince is the first of the launches the host has refused as busy since the last one it took.
	busySince time.Time
}

// syncLink is what is known of the connection to the host's omp. A new run replaces it whole.
type syncLink struct {
	// HostLive marks that the host may still run this job's omp or command: it is stopped before collecting.
	HostLive bool `json:"host_live,omitempty"`
	// Attempts and LastError describe the current reconnect.
	Attempts  int      `json:"attempts,omitempty"`
	LastError hostNote `json:"last_error"`
}

// syncOutcome is what came back from the run.
type syncOutcome struct {
	Result       string     `json:"result,omitempty"`
	ResultBranch string     `json:"result_branch,omitempty"`
	Changed      *bool      `json:"changed,omitempty"`
	Extras       int        `json:"extras,omitempty"`
	Warnings     []hostNote `json:"warnings,omitempty"`
	Error        hostNote   `json:"error"`
	// Unstarted says the job ended before omp ran.
	Unstarted bool `json:"unstarted,omitempty"`
	// CollectedLate marks work that came back after the job's end was reported.
	CollectedLate bool           `json:"collected_late,omitempty"`
	Proposal      *proposalState `json:"proposal,omitempty"`
	// Notice is what the user has to be told besides the job's own report.
	Notice hostNote `json:"notice"`
}

// syncMerge is how the work reaches the repository. A continuation takes over only what next names.
type syncMerge struct {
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
	Landed   bool `json:"landed,omitempty"`
	Attached bool `json:"attached,omitempty"`
	// Unread says that no session has read an attached continuation yet: it needs one to be applied,
	// and the limit on an unread job does not run before the first read.
	Unread bool `json:"unread,omitempty"`
	// When the calling session last read an attached job, and whether it then said it is ending.
	seen time.Time
	gone bool
}

// syncMail is the job's side of the messages between agents.
type syncMail struct {
	// Mail holds the job's messages for a parent session that is not registered.
	Mail []string `json:"team_mail,omitempty"`
	// MailBytes is what the job's agent wrote of them, MailLeftOut how many did not fit.
	MailBytes   int `json:"team_mail_bytes,omitempty"`
	MailLeftOut int `json:"team_mail_left_out,omitempty"`
	// NoTeam is set when a tool cap of the access policy leaves the job without the team tool.
	NoTeam bool `json:"no_team,omitempty"`
}

// syncDisposal is the removal of what the job left behind.
type syncDisposal struct {
	// Discard marks a job that never ran and still has a snapshot or host checkout to remove.
	Discard bool `json:"discard,omitempty"`
	// Removed is when the host's checkout was deleted.
	Removed time.Time `json:"removed,omitempty"`
	// Removing is when a removal of the host's checkout began that is not known to have left it whole.
	Removing time.Time `json:"removing,omitempty"`
	// Kept says why the last removal of the checkout did not happen.
	Kept     hostNote `json:"kept"`
	removing bool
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
		syncPlan:  s.syncPlan,
		syncMerge: syncMerge{SetupBase: s.SetupBase, FrameBase: frame, Attached: s.Attached, Unread: s.Attached, Repair: repair},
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
	return s.underRepair() &&
		(s.Phase == syncWorking || s.Phase == syncReconnecting && s.LastError.Text == "")
}

func (j *Job) phaseLocked() string {
	if j.Sync == nil {
		return ""
	}
	return j.Sync.Phase
}

// agentOverLocked reports a job whose agent has stopped for good: it is final, or its work is on the way back.
func (j *Job) agentOverLocked() bool {
	return j.Status != "running" || j.endingLocked()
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
		// A write in progress already says whether its commit passed the check.
		landed := map[string]any{"state": l.State, "verified": l.Verified || l.Move != nil && l.Move.Verified, "branch": st.Branch}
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

func (j *Job) setEndLocked(end syncEnd) {
	j.Status, j.ExitCode = end.Status, end.ExitCode
	if end.TerminationReason != "" {
		j.TerminationReason = end.TerminationReason
	}
	if j.EndTime.IsZero() {
		j.EndTime = time.Now()
	}
}

// endJobLocked records how a job's run ended. A synced one is final only once its work is back.
func (s *JobStore) endJobLocked(j *Job, end syncEnd) {
	if j.Sync != nil {
		s.endSyncLocked(j, end)
		return
	}
	j.setEndLocked(end)
}

// failSyncLocked ends a synced job for a reason of the hub's, which stays its report.
func (s *JobStore) failSyncLocked(j *Job, report string, exitCode int) {
	j.pinHostReportLocked(report)
	s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: exitCode})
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
	if st == nil || j.agentOverLocked() || st.Phase == syncReconnecting || st.dropCause != "" || j.monitorDone == nil || j.cancelFn == nil {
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
	j.setEndLocked(*j.Sync.Pending)
	j.Sync.Pending, j.Sync.Phase = nil, ""
	if j.Sync.Access.throughGateway() {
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
	compressCaptureLogged(s, j)
}

// beginStartLocked opens a background step that works for the job: the job's end cancels ctx, and what
// stops the agent waits until done is called. The job's mu is held, or nothing else has the job yet.
func (st *jobSync) beginStartLocked() (ctx context.Context, done func()) {
	ctx, cancel := context.WithCancel(context.Background())
	launched := make(chan struct{})
	st.cancel, st.launched = cancel, launched
	return ctx, func() {
		cancel()
		close(launched)
	}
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
		err = waitWhileBusy(ctx, time.Minute, func() error { return s.removeFromHost(ctx, target, j, id) })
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
	if landingNow && j.Sync.Landing.Move != nil {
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

// recoverSync marks, while the store loads, what of a saved job cannot be trusted.
func (s *JobStore) recoverSync(j *Job) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.Sync == nil {
		return
	}
	// A saved process id can be another process's after a reboot, and HostLive covers the host.
	j.PID = 0
	if phase := j.Sync.Phase; j.Status == "running" && (phase == syncWorking || phase == syncReconnecting || phase == syncCollecting) {
		// This hub did not see how the connection ended.
		j.Sync.HostLive = true
	}
}

// settleUnstarted takes up a job that a restart caught before its omp started.
func (s *JobStore) settleUnstarted(j *Job) {
	j.mu.Lock()
	phase := j.Sync.Phase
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
	// Only recorded: resumeSyncJobs goes on to collect or discard.
	s.recordSyncEndLocked(j, syncEnd{Status: "error", ExitCode: -1})
	j.mu.Unlock()
	s.save(j)
	armCompletionNotification(j)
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
	for _, j := range jobs {
		s.settleUnstarted(j)
	}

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
