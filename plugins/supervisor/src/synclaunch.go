package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"
)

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
		if key == "allow_large" || key == "allow_missing" {
			allow, ok := value.(bool)
			if !ok {
				return nil, fmt.Errorf("sync.%s must be true or false", key)
			}
			if key == "allow_large" {
				spec.AllowLarge = allow
			} else {
				spec.AllowMissing = allow
			}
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
			if land != landAuto && land != landBranch && land != landApply {
				return nil, fmt.Errorf(`sync.land must be "auto", "branch" or "apply"`)
			}
			if land != landAuto {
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
			return nil, fmt.Errorf(`sync has no option %q; it takes from: "working" (the default) or "commit", land, allow_large, needs, allow_missing and agent`, key)
		}
		from, _ := value.(string)
		if from != "working" && from != "commit" {
			return nil, fmt.Errorf(`sync.from must be "working" or "commit"`)
		}
		spec.From = from
	}
	return spec, nil
}

// preparedLaunch is a synced launch whose host is known, with what that launch holds until the job
// does. A named host and "auto" each fill it, in their own order.
type preparedLaunch struct {
	// ctx is the one limit of every step before the answer.
	ctx    context.Context
	cancel context.CancelFunc
	jobID  string
	// cwd is the folder asked for, empty for a held job, which has its snapshot.
	cwd, commonDir string
	snap           *repoSnapshot
	machine        string
	hello          *hostHello
	placement      *placement
	slot           *reservation
	down           []hostDownInfo
	held           *heldLaunch
	access         *modelAccess
	lease          *gatewayLease
	modelWarnings  []string
	// woken says that the host gave no answer and its start command started it.
	woken bool
	// started says that the job exists, or a held one has been taken up: the launch limit is over,
	// and the lease is the job's.
	started bool
}

// Only the user's private entry turns a repository on. Nothing is read or asked before that is checked.
func openLaunch(spec jobSpec, jobID string) (_ *preparedLaunch, err error) {
	release := spec.release
	// A held job takes every step here again, with the snapshot the job has.
	if release == nil && strings.TrimSpace(spec.CWD) == "" {
		return nil, fmt.Errorf("sync needs cwd: the folder on the Supervisor host of the repository to copy")
	}
	if err := checkSyncAccess(spec.Caller); err != nil {
		return nil, err
	}
	base, cwd := context.Background(), ""
	if release != nil {
		base = release.ctx
	} else if cwd, err = resolveJobCwd(spec.CWD); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(base, syncLaunchLimit)
	l := &preparedLaunch{ctx: ctx, cancel: cancel, jobID: jobID, cwd: cwd}
	defer func() {
		if err != nil {
			err = l.late(err)
			l.done()
		}
	}()
	if release != nil {
		l.snap = release.snapshot()
		l.commonDir = l.snap.CommonDir
	} else if l.commonDir, err = repoCommonDir(ctx, cwd); err != nil {
		return nil, err
	}
	if err := repoEnabled(l.commonDir); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *preparedLaunch) late(err error) error {
	if err != nil && !l.started && l.ctx.Err() != nil {
		return fmt.Errorf("the launch did not finish within %s, so nothing was started: %w", syncLaunchLimit, err)
	}
	return err
}

func (l *preparedLaunch) done() {
	if l.slot != nil {
		l.slot.release()
	}
	if !l.started && l.lease != nil {
		hubGateway().Revoke(l.jobID)
	}
	if l.snap != nil {
		l.snap.discard()
	}
	l.cancel()
}

// Before anything of the repository is read.
func (s *JobStore) probeNamed(l *preparedLaunch, spec jobSpec, remote *remoteMachine) (err error) {
	if spec.canAnswer() && s.skips().has(sessionKey(spec.Caller, spec.RootSessionID), spec.Machine) {
		if spec.release != nil {
			return errStillWaiting
		}
		return fmt.Errorf("%s is skipped for this session, since it did not answer earlier; nothing was started", spec.Machine)
	}
	asked := time.Now()
	l.hello, err = probeHost(l.ctx, spec.Machine, remote)
	if err != nil && hostAway(err) {
		answers, why, wrong := s.wakeHost(l.ctx, spec, spec.Machine, remote, asked)
		switch {
		case wrong != nil:
			return wrong
		case answers:
			l.woken = true
			l.hello, err = probeHost(l.ctx, spec.Machine, remote)
		case why != "":
			err = fmt.Errorf("%w. %s", err, why)
		}
	}
	if err != nil {
		if spec.release != nil || !spec.canAnswer() || !hostAway(err) {
			return err
		}
		l.down = []hostDownInfo{s.noteHostDown(l.ctx, spec, spec.Machine, hostText(err.Error()), remote)}
		if l.held, err = heldOrRefused(spec, false, []string{spec.Machine}, l.down, err); err != nil {
			return err
		}
		return nil
	}
	return l.checkDisk(spec, remote)
}

// checkDisk is for new work on a host the caller named: "auto" chose by it, and a continuation goes on where its
// checkout is.
func (l *preparedLaunch) checkDisk(spec jobSpec, remote *remoteMachine) error {
	if spec.Sync.Slot != "" || spec.Sync.prior != nil || spec.Sync.propose != nil {
		return nil
	}
	where, err := machineEntry(spec.Machine)
	if err != nil {
		return err
	}
	limits, err := parseLimits(remote.Limits, where)
	if err != nil {
		return unreadable(err)
	}
	if reason := l.hello.tooFull(limits); reason != "" {
		return fmt.Errorf("%s has too little disk space for a new job: %s. Nothing was started. Free some there, name another machine, or ask the user to lower limits.min_free_disk_mb of %s in machines.json", spec.Machine, reason, spec.Machine)
	}
	return nil
}

func (s *JobStore) noteHostDown(ctx context.Context, spec jobSpec, machine, reason string, target *remoteMachine) hostDownInfo {
	info := hostDownInfo{Machine: machine, Reason: reason, Via: hostVia(ctx, target)}
	if spec.HostDown == hostDownSkip {
		info.Skipped = true
		if err := s.skips().set(sessionKey(spec.Caller, spec.RootSessionID), machine, true); err != nil {
			log.Printf("the skip of %s could not be saved: %v", machine, err)
		}
	}
	return info
}

func heldOrRefused(spec jobSpec, auto bool, could []string, down []hostDownInfo, refusal error) (*heldLaunch, error) {
	if spec.HostDown == hostDownAsk && len(could) > 0 {
		return &heldLaunch{Auto: auto, Hosts: could, Down: down}, nil
	}
	var skipped []string
	for _, host := range down {
		if host.Skipped {
			skipped = append(skipped, host.Machine)
		}
	}
	switch {
	case len(skipped) == 0:
		return nil, refusal
	case auto:
		return nil, fmt.Errorf("%w. Skipped for this session from now on: %s", refusal, strings.Join(skipped, ", "))
	}
	return nil, fmt.Errorf("%w. %s is skipped for this session from now on", refusal, skipped[0])
}

// A named host is asked for the model before the snapshot is taken; "auto" needed the snapshot to choose.
func (s *JobStore) prepareLaunch(spec jobSpec, remote *remoteMachine, jobID string, want modelWanted) (_ *preparedLaunch, err error) {
	l := spec.prepared
	if l == nil {
		if l, err = openLaunch(spec, jobID); err != nil {
			return nil, err
		}
	}
	defer func() {
		if err != nil {
			err = l.late(err)
			l.done()
		}
	}()
	if spec.prepared == nil {
		if err = s.probeNamed(l, spec, remote); err != nil {
			return nil, err
		}
	}
	// Before anything of the repository is read: a host that cannot run the model gets no snapshot.
	// A held job's host is asked when it answers.
	if l.held == nil {
		if l.access, l.lease, l.modelWarnings, err = chooseModelAccess(l.ctx, remote, spec.Machine, jobID, want); err != nil {
			return nil, err
		}
	} else {
		l.hello = &hostHello{}
	}
	if l.snap == nil {
		if l.snap, err = takeSnapshot(l.ctx, l.cwd, jobID, spec.Sync.From == "commit"); err != nil {
			return nil, err
		}
	}
	if commit := spec.Sync.commit; commit != "" {
		l.snap.Head, l.snap.Base, l.snap.Branch = commit, commit, ""
	}
	return l, nil
}

// The snapshot is taken while the caller waits, so it holds the files as they were; the transfer runs afterwards.
func startSyncJob(spec jobSpec, remote *remoteMachine, job *Job, decide func(*Job), limit time.Duration, want modelWanted) (_ *Job, err error) {
	store := globalStore
	reserved := store.takeSlot(spec.Sync.Slot, spec.Machine, job.ID)
	defer func() {
		if reserved != nil && err != nil {
			reserved.release()
		}
	}()
	l, err := store.prepareLaunch(spec, remote, job.ID, want)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = l.late(err)
		l.done()
	}()
	hub, err := hubID()
	if err != nil {
		return nil, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	snap, hello := l.snap, l.hello
	config, err := loadRepoConfig(l.ctx, snap, hello.Platform)
	if err == nil {
		err = l.checkNeeds(spec, remote, config)
	}
	if err == nil {
		err = checkSnapshotSafe(l.ctx, snap, config, spec.Sync.AllowLarge)
		var large *tooLargeError
		var secrets *secretsError
		switch {
		case errors.As(err, &large):
			err = fmt.Errorf("%w\nAsk the user. Only after they agreed, launch again with sync.allow_large: true.", err)
		case errors.As(err, &secrets):
			err = fmt.Errorf("%w Then launch again.", err)
		}
	}
	if err != nil {
		return nil, err
	}
	logFile, err := os.OpenFile(job.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	logFile.Close()

	land := spec.Sync.Land
	if why := config.keepsFromLanding(snap.Branch); why != "" {
		if land == landApply {
			return nil, fmt.Errorf("%s for this repository, so no work may be written into the folder; nothing was started", why)
		}
		// For a protected branch the landing says why it waits, and asks again for a follow-up.
		if config.Land == landBranch {
			land = landBranch
		}
	}
	agent := spec.Sync.agent
	var kept *jobAgent
	// The snapshot's warnings are about files here; the others name the host.
	var warnings []hostNote
	for _, text := range snap.Warnings {
		warnings = append(warnings, hostNote{Text: text})
	}
	if l.woken {
		warnings = append(warnings, hostNote{spec.Machine, wokenWarning(spec.Machine)})
	}
	for _, text := range l.modelWarnings {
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

	job.CWD = ""
	job.Sync = &jobSync{
		Phase: syncPreparing,
		syncPlan: syncPlan{
			From: spec.Sync.From,
			Root: snap.Root, CommonDir: snap.CommonDir, Subdir: snap.Subdir, Branch: snap.Branch, Head: snap.Head, Base: snap.Base,
			RepoKey: syncRepoKey(hub, snap.CommonDir), CheckoutID: job.ID,
			Setup: config.Setup, Check: config.Check, Platform: hello.Platform, EnvFile: config.EnvFile, HostCopy: config.HostCopies[spec.Machine],
			Land:   land,
			Agent:  kept,
			Access: l.access,
			PickID: hello.TakesSessionID,
		},
		syncOutcome: syncOutcome{Proposal: spec.Sync.propose, Warnings: warnings},
		syncMerge:   syncMerge{Attached: spec.Sync.Attached},
	}
	if l.held == nil {
		job.Sync.Placement = l.placement
	}
	spec.lease = l.lease
	if release := spec.release; release != nil {
		l.started = true
		return release.job, store.startReleased(spec, job.Sync, decide, l.slot, remote)
	}
	job.reportAccessModel(l.access)
	job.hostDown = l.down
	if held := l.held; held != nil {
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
	if l.slot != nil {
		// Before the job is counted, so that no other choice counts it twice.
		l.slot.attach(job.ID)
	}
	prepareCtx, done := job.Sync.beginStartLocked()
	spec.prepared = nil
	store.add(job)
	job.mu.Lock()
	store.armDeadlineLocked(job)
	job.mu.Unlock()

	l.started = true
	if job.Sync.Attached {
		store.endUnread(job)
	}
	// The ref is written only once a record names the job, so a killed hub leaves none behind.
	if err := snap.keep(context.Background()); err != nil {
		done()
		store.settlePrepare(job, fmt.Errorf("the snapshot could not be stored: %w", err))
		return job, nil
	}
	if l.held != nil {
		done()
		store.holdSync(job)
		return job, nil
	}
	goSync(func() { store.prepareSync(prepareCtx, job, spec, remote, done) })
	return job, nil
}

// Until omp names its own model.
func (j *Job) reportAccessModel(access *modelAccess) {
	if access != nil {
		j.Model = modelBase(access.Model)
		j.ModelResolved = j.Model
	}
}

func continueSyncLater(spec jobSpec, job *Job, remote *remoteMachine, limit time.Duration) (*Job, error) {
	store := globalStore
	logFile, err := os.OpenFile(job.LogPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	logFile.Close()

	job.Sync = spec.Sync.prior
	job.Sync.Phase = syncPreparing
	ctx, done := job.Sync.beginStartLocked()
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
		defer done()
		err := store.wakeForContinuation(ctx, job, spec, remote)
		if err == nil {
			err = store.startPrepared(ctx, job, spec)
		}
		store.settlePrepare(job, err)
	})
	return job, nil
}

func wokenWarning(machine string) string {
	return machine + " did not answer, so its start command was run and it was started for this job."
}

// wakeForContinuation asks only a host that has a start command, so that no other continuation waits for a second
// connection. The launch that follows goes on also when the host could not be started, and deals with what is wrong.
func (s *JobStore) wakeForContinuation(ctx context.Context, j *Job, spec jobSpec, remote *remoteMachine) error {
	if remote.Start == nil {
		return nil
	}
	asked := time.Now()
	if _, err := probeHost(ctx, spec.Machine, remote); err == nil || !hostAway(err) {
		return nil
	}
	answers, why, err := s.wakeHost(ctx, spec, spec.Machine, remote, asked)
	if answers {
		why = wokenWarning(spec.Machine)
	} else if why != "" {
		why = spec.Machine + " did not answer. " + why
	}
	if why != "" {
		j.mu.Lock()
		j.Sync.addWarningsLocked(spec.Machine, why)
		j.mu.Unlock()
	}
	return err
}

// Called right before a launch line is written, to record what a restart needs to know of it.
func (s *JobStore) beginLaunch(attach *workerAttach, launchID, prompt string) error {
	j := attach.job
	j.mu.Lock()
	if j.agentOverLocked() {
		j.mu.Unlock()
		return fmt.Errorf("job %s ended before omp started", j.ID)
	}
	// Only a launch that takes a cut off turn up again goes on with it: a quota resume, or a reconnect
	// that does not give the task anew. Any other starts a turn of the task, whether or not omp's frame
	// of its prompt is heard.
	j.beginTurnLocked(launchID, prompt, attach.attempt == 0 && (!attach.reconnect || attach.retold))
	if !attach.reconnect && attach.attempt == 0 && j.Sync.starting() {
		j.Sync.Phase = syncWorking
	}
	j.mu.Unlock()
	return s.save(j)
}

func (s *JobStore) prepareSync(ctx context.Context, j *Job, spec jobSpec, remote *remoteMachine, done func()) {
	defer done()
	s.settlePrepare(j, s.sendAndStart(ctx, j, spec, remote))
}

func (s *JobStore) settlePrepare(j *Job, err error) {
	j.mu.Lock()
	// A start that fails as the hub stops, say for its closed gateway, is no failure of the job: the next
	// start judges it, and ends one that is not held as interrupted while preparing.
	if err != nil && !claimsNothing() && !j.agentOverLocked() {
		s.failSyncLocked(j, fmt.Sprintf("The synced job could not start on %s: %s", j.Machine, sanitizeSecretString(err.Error())), -1)
		log.Printf("job %s: %s", j.ID, j.Report)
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
	if j.agentOverLocked() {
		j.mu.Unlock()
		return nil
	}
	setup := j.Sync.Setup != "" || j.Sync.EnvFile != ""
	j.Sync.Checkout, j.Sync.Kind = checkout.Checkout, checkout.Kind
	if setup {
		// Its command runs on the host until the host's answer says otherwise, also across a restart.
		j.Sync.Phase, j.Sync.HostLive = syncSetup, true
	}
	j.hostWarnsLocked(checkout.Warnings)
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
		ended := j.agentOverLocked()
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

// The checkout is there and setup has run, so a host that was away or busy is only asked for omp again.
func (s *JobStore) startPrepared(ctx context.Context, j *Job, spec jobSpec) error {
	delay := syncRetryDelay
	for retries := 0; ; retries++ {
		_, err := startJob(spec)
		if err == nil || !hostMayAnswerLater(err) || retries == maxSetupRetries {
			return err
		}
		j.mu.RLock()
		ended := j.agentOverLocked()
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
	if j.agentOverLocked() || j.Sync.Phase != syncWorking {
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
