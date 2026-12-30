package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

const defaultCheckoutDays = 7

var (
	checkoutCleanupDelay    = 5 * time.Minute
	checkoutCleanupInterval = time.Hour
	// checkoutHostLimit bounds one sync_list or sync_remove.
	checkoutHostLimit = 2 * time.Minute
)

func checkoutKeep() time.Duration {
	days := defaultCheckoutDays
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("SUPERVISOR_CHECKOUT_DAYS"))); err == nil && n > 0 && n <= 36500 {
		days = n
	}
	return time.Duration(days) * 24 * time.Hour
}

// startCheckoutCleaner removes finished checkouts a while after start and then hourly. One goroutine
// waits for each run, so two never overlap. The returned func ends it.
func startCheckoutCleaner() (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	delay, interval := checkoutCleanupDelay, checkoutCleanupInterval
	go func() {
		defer close(done)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		for {
			select {
			case <-quit:
				return
			case <-timer.C:
			}
			ran := make(chan struct{})
			goSync(func() {
				defer close(ran)
				globalStore.cleanCheckouts()
			})
			<-ran
			timer.Reset(interval)
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}

// checkoutKey names one checkout on one host; a job and its continuations share it.
type checkoutKey struct{ machine, id string }

// checkoutJobs groups the synced jobs by their checkout, the newest first.
func (s *JobStore) checkoutJobs() map[checkoutKey][]*Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	groups := map[checkoutKey][]*Job{}
	started := map[*Job]time.Time{}
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.Sync != nil {
			key := checkoutKey{j.Machine, j.Sync.CheckoutID}
			groups[key] = append(groups[key], j)
			started[j] = j.StartTime
		}
		j.mu.RUnlock()
	}
	for _, jobs := range groups {
		slices.SortFunc(jobs, func(a, b *Job) int { return started[b].Compare(started[a]) })
	}
	return groups
}

// removalLocked says when the checkout of its newest job may go, or why it may not.
func (j *Job) removalLocked() (due time.Time, stays string) {
	st := j.Sync
	switch {
	case !st.Removed.IsZero():
		return due, "the checkout was already removed"
	case j.quotaPausedLocked():
		return due, "the job is paused until its provider quota resets"
	case j.Status == "running":
		return due, strings.TrimSpace("the job is still running " + st.Phase)
	case st.Discard:
		return due, "the job never ran and its checkout is being discarded"
	}
	used := j.EndTime
	if used.IsZero() {
		used = j.StartTime
	}
	if st.Landed {
		return used, ""
	}
	return used.Add(checkoutKeep()), ""
}

// claimCheckout holds the checkout for one removal. Until release, no job can be continued in it.
func (s *JobStore) claimCheckout(key checkoutKey, anyAge bool) (jobs []*Job, st jobSync, release func(), err error) {
	continuationMu.Lock()
	defer continuationMu.Unlock()
	jobs = s.checkoutJobs()[key]
	if len(jobs) == 0 {
		return nil, st, nil, errors.New("this hub has no record of the job")
	}
	newest := jobs[0]
	newest.mu.RLock()
	due, stays := newest.removalLocked()
	switch {
	case newest.Sync.removing:
		stays = "the checkout is already being removed or collected"
	case stays == "" && !anyAge && due.After(time.Now()):
		stays = "the checkout is kept until " + due.UTC().Format(time.RFC3339)
	}
	st = *newest.Sync
	newest.mu.RUnlock()
	if stays != "" {
		return nil, st, nil, errors.New(stays)
	}
	mark := func(removing bool) {
		for _, j := range jobs {
			j.mu.Lock()
			j.Sync.removing = removing
			j.mu.Unlock()
		}
	}
	mark(true)
	return jobs, st, func() { mark(false) }, nil
}

// checkoutGoneLocked refuses a continuation that would start in a checkout that is gone or going.
func (j *Job) checkoutGoneLocked() error {
	st := j.Sync
	switch {
	case st == nil:
		return nil
	case st.removing:
		return fmt.Errorf("the checkout of job %s on %s is being removed, or its work collected, right now; send the message again in a minute to see where its work is", j.ID, j.Machine)
	case st.Removed.IsZero():
		return nil
	}
	work := "it brought back no changes"
	if st.ResultBranch != "" {
		work = fmt.Sprintf("its work is on branch %s in %s", st.ResultBranch, st.Root)
	}
	return fmt.Errorf("the checkout of job %s on %s was removed on %s, so it cannot be continued; %s. Start a new run with sync",
		j.ID, j.Machine, st.Removed.UTC().Format(time.DateOnly), work)
}

// removeCheckout removes one checkout once everything in it is in the source repository. listed is
// what the host holds for this hub.
func (s *JobStore) removeCheckout(target *remoteMachine, listed map[string]hostListed, key checkoutKey, anyAge bool) error {
	jobs, st, release, err := s.claimCheckout(key, anyAge)
	if err != nil {
		return err
	}
	defer release()
	newest := jobs[0]

	entry, present := listed[key.id]
	switch {
	case present && entry.Running:
		err = errors.New("something is still running in the checkout on the host")
	case present:
		err = bringBack(target, newest, st)
		s.recordCollected(jobs)
		// A removal that began refuses a collection; the work was fetched before it did.
		var refused *hostError
		if errors.As(err, &refused) && refused.Code == "checkout_removed" {
			err = nil
		}
	}
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), checkoutHostLimit)
		defer cancel()
		err = hostSyncRemove(ctx, target, key.id)
	}
	if err != nil {
		newest.mu.Lock()
		newest.Sync.Kept = sanitizeSecretString(err.Error())
		newest.mu.Unlock()
		s.save(newest)
		return err
	}
	dropAgentPrompt(key.id)
	now := time.Now()
	for _, j := range jobs {
		j.mu.Lock()
		j.Sync.Removed, j.Sync.Kept = now, ""
		j.mu.Unlock()
		s.save(j)
	}
	log.Printf("job %s: removed its checkout from %s", newest.ID, key.machine)
	return nil
}

// bringBack collects the checkout once more and returns nil only when the source repository holds, under
// a ref, everything the host has.
func bringBack(target *remoteMachine, j *Job, st jobSync) error {
	ctx, cancel := context.WithTimeout(context.Background(), syncCollectLimit)
	defer cancel()
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	if _, err := os.Stat(root); err != nil {
		return fmt.Errorf("the source repository %s is gone: %w", st.Root, err)
	}
	var branch string
	aside := st.setsAsideLocked()
	collected, err := hostSyncCollect(ctx, target, st.RepoKey, st.CheckoutID, st.Base, func(found hostCollected, bundle io.Reader) error {
		if aside {
			found, _ = setAside(found, st.Result)
		}
		want := found.Extras
		if found.Changed {
			want = append(slices.Clone(want), found.Commit)
		}
		// With nothing new, fetching could only drop extra refs an earlier collection brought back.
		if missing, err := unheldCommit(ctx, root, want); err != nil || missing == "" {
			return err
		}
		commit := ""
		if found.Changed {
			have, err := gitCommit(ctx, root, found.Commit)
			if err != nil {
				return err
			}
			if have == "" {
				commit = found.Commit
			}
		}
		var err error
		branch, err = fetchResult(ctx, root, j.ID, commit, found.Extras, bundle)
		return err
	})
	if err != nil {
		return err
	}
	if aside {
		collected, aside = setAside(collected, st.Result)
	}
	want := collected.Extras
	// A setup commit alone is not the job's work.
	if collected.Commit != st.Base && collected.Commit != collected.SetupBase {
		want = append(slices.Clone(want), collected.Commit)
	}
	if collected.Changed {
		// Also where another ref holds the commit: the job names a branch of its own for its result.
		if branch == "" && (st.ResultBranch == "" || st.Result != collected.Commit) {
			if branch, err = setResult(ctx, root, j.ID, collected.Commit); err != nil {
				return err
			}
		}
		if isObjectID(collected.SetupBase) {
			if _, err := gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+j.ID+"/setup", collected.SetupBase); err != nil {
				return err
			}
		}
	}
	missing, err := unheldCommit(ctx, root, want)
	if err != nil {
		return err
	}
	if missing != "" {
		return fmt.Errorf("commit %s of the checkout is under no ref in %s", clipText(missing, 80), root)
	}
	changed := collected.Changed || aside
	j.mu.Lock()
	j.Sync.Changed, j.Sync.Extras, j.Sync.Error = &changed, len(collected.Extras), ""
	j.Sync.SetupBase, j.Sync.Unfinished = collected.SetupBase, collected.Unfinished
	if changed {
		j.Sync.Result = collected.Commit
		if branch != "" {
			j.Sync.ResultBranch = branch
		}
	}
	for _, warning := range collected.Warnings {
		if warning = hostText(warning); !slices.Contains(j.Sync.Warnings, warning) {
			j.Sync.Warnings = append(j.Sync.Warnings, warning)
		}
	}
	j.mu.Unlock()
	if collected.OnlyHere {
		return fmt.Errorf("the checkout holds work that cannot be brought back: %s", hostText(strings.Join(collected.Warnings, " ")))
	}
	return nil
}

// unheldCommit returns the first of ids that no ref of the repository reaches.
func unheldCommit(ctx context.Context, root string, ids []string) (string, error) {
	for _, id := range ids {
		if !isObjectID(id) {
			return id, nil
		}
		have, err := gitCommit(ctx, root, id)
		if err != nil {
			return "", err
		}
		if have == "" {
			return id, nil
		}
		ref, err := gitOutput(ctx, root, nil, "for-each-ref", "--count=1", "--format=%(refname)", "--contains="+id)
		if err != nil {
			return "", err
		}
		if ref == "" {
			return id, nil
		}
	}
	return "", nil
}

// listCheckouts asks one host for this hub's checkouts, by job id.
func listCheckouts(machine string, sizes bool) (*remoteMachine, map[string]hostListed, error) {
	target, err := resolveRemoteMachine(machine)
	if err != nil {
		return nil, nil, err
	}
	if target == nil {
		return nil, nil, fmt.Errorf("machine %s is no longer configured as a remote host", machine)
	}
	ctx, cancel := context.WithTimeout(context.Background(), checkoutHostLimit)
	defer cancel()
	found, err := hostSyncList(ctx, target, sizes)
	if err != nil {
		return nil, nil, err
	}
	listed := make(map[string]hostListed, len(found))
	for _, entry := range found {
		listed[entry.JobID] = entry
	}
	return target, listed, nil
}

// cleanCheckouts fetches the work of finished jobs whose collection failed, and removes every checkout
// that is due, one host at a time. A host with nothing to do is not contacted.
func (s *JobStore) cleanCheckouts() {
	s.cleanLandCheckouts()
	s.collectLate()
	due := map[string][]checkoutKey{}
	now := time.Now()
	for key, jobs := range s.checkoutJobs() {
		jobs[0].mu.RLock()
		at, stays := jobs[0].removalLocked()
		jobs[0].mu.RUnlock()
		if stays == "" && !at.After(now) {
			due[key.machine] = append(due[key.machine], key)
		}
	}
	machines := make([]string, 0, len(due))
	for machine := range due {
		machines = append(machines, machine)
	}
	sort.Strings(machines)
	for _, machine := range machines {
		target, listed, err := listCheckouts(machine, false)
		if err != nil {
			log.Printf("checkouts on %s are left for the next run: %v", machine, err)
			continue
		}
		for _, key := range due[machine] {
			err := s.removeCheckout(target, listed, key, false)
			if err == nil {
				continue
			}
			log.Printf("job %s: its checkout on %s stays: %s", key.id, machine, sanitizeSecretString(err.Error()))
			var unreachable *hostUnreachable
			if errors.As(err, &unreachable) {
				break
			}
		}
	}
}

// collectLate collects once more what could not be collected when its job ended.
func (s *JobStore) collectLate() {
	away := map[string]bool{}
	for key, jobs := range s.checkoutJobs() {
		newest := jobs[0]
		newest.mu.RLock()
		st := newest.Sync
		failed := newest.Status != "running" && st.Error != "" && st.Checkout != "" && st.Removed.IsZero() && !st.Discard
		newest.mu.RUnlock()
		if !failed || away[key.machine] {
			continue
		}
		err := s.collectLateOne(key)
		if err == nil {
			continue
		}
		log.Printf("job %s: its work is still on %s: %s", key.id, key.machine, sanitizeSecretString(err.Error()))
		var unreachable *hostUnreachable
		away[key.machine] = errors.As(err, &unreachable)
	}
}

func (s *JobStore) collectLateOne(key checkoutKey) error {
	// The claim keeps a continuation from starting in the checkout meanwhile.
	jobs, st, release, err := s.claimCheckout(key, true)
	if err != nil {
		return err
	}
	defer release()
	target, err := resolveRemoteMachine(key.machine)
	if err != nil {
		return err
	}
	if target == nil {
		return fmt.Errorf("machine %s is no longer configured as a remote host", key.machine)
	}
	if st.HostLive {
		ctx, cancel := context.WithTimeout(context.Background(), checkoutHostLimit)
		defer cancel()
		if err := stopLateAgent(ctx, target, st); err != nil {
			return err
		}
		jobs[0].mu.Lock()
		jobs[0].Sync.HostLive = false
		jobs[0].mu.Unlock()
	}
	err = bringBack(target, jobs[0], st)
	s.recordCollected(jobs)
	return err
}

func stopLateAgent(ctx context.Context, target *remoteMachine, st jobSync) error {
	return stopHostAgent(ctx, target, st.CheckoutID, st.LaunchID)
}

// recordCollected saves the jobs of a checkout after a collection. The newest job's result holds the
// work of the earlier ones, so their failure to collect is over with its own.
func (s *JobStore) recordCollected(jobs []*Job) {
	newest := jobs[0]
	newest.mu.RLock()
	collected, branch := newest.Sync.Error == "", newest.Sync.ResultBranch
	newest.mu.RUnlock()
	for _, j := range jobs {
		j.mu.Lock()
		if collected && j.Sync.Error != "" {
			j.Sync.Error = ""
			if j.Sync.ResultBranch == "" {
				j.Sync.ResultBranch = branch
			}
		}
		j.mu.Unlock()
		s.save(j)
	}
}

// cleanLandCheckouts removes the checkouts of checks that a landing could not remove itself.
func (s *JobStore) cleanLandCheckouts() {
	s.mu.RLock()
	var left []*Job
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.Sync != nil && j.Sync.LandCheckout && j.Sync.Phase != syncLanding {
			left = append(left, j)
		}
		j.mu.RUnlock()
	}
	s.mu.RUnlock()
	for _, j := range left {
		_ = s.removeLandCheckout(context.Background(), j)
	}
}

func handleCheckouts(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := request.GetArguments()
	if id := strings.TrimSpace(getStringArg(args, "remove", "")); id != "" {
		return removeCheckoutCall(ctx, args, id)
	}
	groups := globalStore.checkoutJobs()
	byMachine := map[string]map[string][]*Job{}
	for key, jobs := range groups {
		if byMachine[key.machine] == nil {
			byMachine[key.machine] = map[string][]*Job{}
		}
		byMachine[key.machine][key.id] = jobs
	}
	// A host no job of this hub names may still hold checkouts whose records are gone.
	targets, err := loadRemoteMachines()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return mcp.NewToolResultError(err.Error()), nil
	}
	for machine, target := range targets {
		if byMachine[machine] == nil && !backendKind(target.Kind) && machine != localMachineName() {
			byMachine[machine] = nil
		}
	}
	machines := make([]string, 0, len(byMachine))
	for machine := range byMachine {
		if checkMachineVisible(ctx, machine) == nil {
			machines = append(machines, machine)
		}
	}
	sort.Strings(machines)
	found := make([][]map[string]any, len(machines))
	var wg sync.WaitGroup
	for i, machine := range machines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			found[i] = hostCheckoutRows(ctx, machine, byMachine[machine])
		}()
	}
	wg.Wait()
	rows := []map[string]any{}
	for _, of := range found {
		rows = append(rows, of...)
	}
	return jsonToolResult(map[string]any{"checkouts": rows, "count": len(rows)})
}

// hostCheckoutRows lists one host's checkouts. jobs is nil for a host no job of this hub names.
func hostCheckoutRows(ctx context.Context, machine string, jobs map[string][]*Job) []map[string]any {
	failed := func(err error) []map[string]any {
		return []map[string]any{{"host": machine, "error": sanitizeSecretString(err.Error())}}
	}
	if jobs == nil {
		// An old launcher would take sync_list for a launch, and it holds no checkout.
		target, err := resolveRemoteMachine(machine)
		if err == nil {
			_, err = probeHost(ctx, machine, target)
		}
		if err != nil {
			var refused *hostError
			if errors.As(err, &refused) && refused.Code == "old_launcher" {
				return nil
			}
			return failed(err)
		}
	}
	_, listed, err := listCheckouts(machine, true)
	if err != nil {
		return failed(err)
	}
	ids := make([]string, 0, len(listed))
	for id := range listed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	rows := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, checkoutRow(machine, listed[id], jobs[id]))
	}
	return rows
}

func checkoutRow(machine string, entry hostListed, jobs []*Job) map[string]any {
	row := map[string]any{"host": machine, "job_id": entry.JobID, "bytes": entry.Bytes}
	if created, err := time.Parse(time.RFC3339, entry.Created); err == nil {
		row["age"] = time.Since(created).Truncate(time.Minute).String()
	}
	if job, ok := strings.CutPrefix(entry.JobID, landCheckStem); ok && len(jobs) == 0 {
		row["stays"] = fmt.Sprintf("it holds the check of job %s's landing and goes with it", job)
		return row
	}
	if len(jobs) == 0 {
		row["stays"] = "this hub has no record of the job"
		return row
	}
	j := jobs[0]
	j.mu.RLock()
	defer j.mu.RUnlock()
	row["job_id"], row["repo"] = j.ID, j.Sync.Root
	if j.ID != entry.JobID {
		row["checkout_id"] = entry.JobID
	}
	due, stays := j.removalLocked()
	now := time.Now()
	switch {
	case stays != "":
		row["stays"] = stays
	case entry.Running:
		row["stays"] = "something is still running in the checkout on the host"
	case due.After(now):
		row["removes_at"] = due.UTC().Format(time.RFC3339)
	case j.Sync.Kept != "":
		row["stays"] = j.Sync.Kept
	default:
		row["removes_at"] = "the next run"
	}
	return row
}

func removeCheckoutCall(ctx context.Context, args map[string]any, id string) (*mcp.CallToolResult, error) {
	job := globalStore.get(id)
	if job == nil {
		return mcp.NewToolResultError(fmt.Sprintf("job %q not found", id)), nil
	}
	job.mu.RLock()
	key, synced := checkoutKey{machine: job.Machine}, job.Sync != nil
	if synced {
		key.id = job.Sync.CheckoutID
	}
	job.mu.RUnlock()
	if !synced {
		return mcp.NewToolResultError(fmt.Sprintf("job %s was not started with sync, so it has no checkout", id)), nil
	}
	if err := checkMachineVisible(ctx, key.machine); err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	// The newest job of the checkout loses the most, so the caller has to be its parent as well.
	if newest := globalStore.checkoutJobs()[key][0]; !callerLinkedJob(args, job) || !callerLinkedJob(args, newest) {
		return mcp.NewToolResultError("caller session is not a parent of this job"), nil
	}
	target, listed, err := listCheckouts(key.machine, false)
	if err == nil {
		err = globalStore.removeCheckout(target, listed, key, true)
	}
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("the checkout of job %s on %s stays: %s", id, key.machine, sanitizeSecretString(err.Error()))), nil
	}
	return jsonToolResult(map[string]any{"job_id": id, "host": key.machine, "removed": true})
}
