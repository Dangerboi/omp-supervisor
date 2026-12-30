package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"time"
)

// The hub compares what the running jobs of one family and repository changed, and tells each side once
// about a file both work on. Nothing is blocked or landed by it.

var teamOverlapEvery = time.Minute

const (
	teamOverlapCall  = 30 * time.Second
	teamOverlapNamed = 20
	teamUserSide     = "parent"
	// teamHelloFor is how long a host's answer about its launcher holds.
	teamHelloFor = 10 * time.Minute
	// Past this many paths git is asked about the whole folder.
	teamPathsNamed = 100
)

type launcherKnows struct {
	lists bool
	asked time.Time
}

// teamGroups are the jobs that share a family and a repository, where there are at least two.
func (s *JobStore) teamGroups() map[string][]*Job {
	groups := map[string][]*Job{}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.Status == "running" && j.teamMemberLocked() && j.Sync.Pending == nil {
			key := j.RootSessionID + "\x00" + j.Caller + "\x00" + j.Sync.CommonDir
			groups[key] = append(groups[key], j)
		}
		j.mu.RUnlock()
	}
	for key, jobs := range groups {
		if len(jobs) < 2 {
			delete(groups, key)
			continue
		}
		slices.SortFunc(jobs, func(a, b *Job) int { return strings.Compare(a.ID, b.ID) })
	}
	return groups
}

// watchOverlaps runs the comparison for as long as two jobs of a repository run.
func (h *teamHub) watchOverlaps() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.watching || len(h.store.teamGroups()) == 0 {
		return
	}
	h.watching = true
	goSync(func() {
		timer := time.NewTimer(teamOverlapEvery)
		defer timer.Stop()
		for {
			select {
			case <-timer.C:
				h.checkOverlaps(context.Background())
				timer.Reset(teamOverlapEvery)
			case <-h.ended:
			}
			h.mu.Lock()
			if len(h.store.teamGroups()) == 0 {
				h.watching = false
				h.mu.Unlock()
				return
			}
			h.mu.Unlock()
		}
	})
}

type teamSide struct {
	job   *Job
	base  string
	files []string
}

// working is the snapshot of a job whose checkout is at rest: not being set, repaired or collected.
func (j *Job) working() (machine, checkout, base string, ok bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	st := j.Sync
	if j.Status != "running" || st.Pending != nil || st.Phase != syncWorking || st.Checkout == "" {
		return "", "", "", false
	}
	return j.Machine, st.CheckoutID, firstNonEmpty(st.FrameBase, st.SetupBase, st.Base), true
}

func hostChangedFiles(ctx context.Context, target *remoteMachine, checkoutID, base string) ([]string, error) {
	const op = "changed_files"
	hub, err := hubID()
	if err != nil {
		return nil, err
	}
	request := map[string]any{"op": op, "job_id": checkoutID, "hub_id": hub, "base": base}
	var reply struct {
		Type  string   `json:"type"`
		Files []string `json:"files"`
	}
	err = hostCall(ctx, target, op, request, nil, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Type == op })
	})
	return reply.Files, err
}

// lists reports whether the host's launcher answers changed_files: an older one would take the
// request for a launch.
func (h *teamHub) lists(ctx context.Context, machine string, target *remoteMachine) (bool, error) {
	h.mu.Lock()
	known, ok := h.launchers[machine]
	h.mu.Unlock()
	if ok && time.Since(known.asked) < teamHelloFor {
		return known.lists, nil
	}
	hello, err := probeHost(ctx, machine, target)
	if err != nil {
		return false, err
	}
	known = launcherKnows{lists: slices.Contains(hello.Features, "changed_files"), asked: time.Now()}
	h.mu.Lock()
	h.launchers[machine] = known
	h.mu.Unlock()
	return known.lists, nil
}

func (h *teamHub) checkOverlaps(ctx context.Context) {
	for _, jobs := range h.store.teamGroups() {
		var sides []teamSide
		landing := false
		for _, j := range jobs {
			j.mu.RLock()
			landing = landing || j.Sync.Phase == syncLanding
			j.mu.RUnlock()
			machine, checkout, base, ok := j.working()
			if !ok {
				continue
			}
			call, cancel := context.WithTimeout(ctx, teamOverlapCall)
			files, err := func() ([]string, error) {
				target, err := syncTarget(machine)
				if err != nil {
					return nil, err
				}
				if lists, err := h.lists(call, machine, target); err != nil || !lists {
					return nil, err
				}
				return hostChangedFiles(call, target, checkout, base)
			}()
			cancel()
			if err != nil {
				log.Printf("job %s: its changed files could not be listed: %v", j.ID, err)
				continue
			}
			// A landing or repair that began meanwhile moves files of its own.
			if _, _, after, still := j.working(); still && after == base {
				j.mu.RLock()
				snapshot := j.Sync.Base
				j.mu.RUnlock()
				sides = append(sides, teamSide{job: j, base: snapshot, files: files})
			}
		}
		var user []teamSide
		// While one lands, the folder holds what the hub itself is moving.
		if !landing && len(sides) > 0 {
			user = userOverlaps(ctx, sides)
		}
		h.warn(sides, user)
	}
}

// userOverlaps are, per job, the files it changes that the user has edited in the folder since the
// job's snapshot and not committed.
func userOverlaps(ctx context.Context, sides []teamSide) []teamSide {
	sides[0].job.mu.RLock()
	root := sides[0].job.Sync.Root
	sides[0].job.mu.RUnlock()
	changed := map[string]bool{}
	for _, side := range sides {
		for _, file := range side.files {
			changed[file] = true
		}
	}
	if len(changed) == 0 {
		return nil
	}
	args := []string{"--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all"}
	if len(changed) <= teamPathsNamed {
		args = append(args, "--")
		for file := range changed {
			args = append(args, ":(literal)"+file)
		}
	}
	status, err := gitOutput(ctx, root, nil, args...)
	if err != nil {
		log.Printf("the changes in %s could not be listed: %v", root, err)
		return nil
	}
	edited := map[string]bool{}
	for _, entry := range strings.Split(status, "\x00") {
		if len(entry) > 3 {
			edited[entry[3:]] = true
		}
	}
	var out []teamSide
	for _, side := range sides {
		files := slices.DeleteFunc(slices.Clone(side.files), func(file string) bool { return !edited[file] })
		if files = differing(ctx, root, side.base, files); len(files) > 0 {
			out = append(out, teamSide{job: side.job, files: files})
		}
	}
	return out
}

// differing are the files whose content in the folder is not what the snapshot holds: an edit from
// before the snapshot is one the job has.
func differing(ctx context.Context, root, snapshot string, files []string) []string {
	if len(files) == 0 {
		return nil
	}
	before := map[string]string{}
	args := []string{"ls-tree", "-z", snapshot, "--"}
	for _, file := range files {
		args = append(args, ":(literal)"+file)
	}
	tree, err := gitOutput(ctx, root, nil, args...)
	if err != nil {
		log.Printf("the snapshot %s could not be listed: %v", snapshot, err)
		return nil
	}
	for _, entry := range strings.Split(tree, "\x00") {
		if meta, path, ok := strings.Cut(entry, "\t"); ok {
			before[path] = meta[strings.LastIndexByte(meta, ' ')+1:]
		}
	}
	return slices.DeleteFunc(files, func(file string) bool {
		// A file that is gone reads as "", like one the snapshot does not hold.
		now, _ := gitOutput(ctx, root, nil, "hash-object", "--", file)
		return before[file] == now
	})
}

func fileList(files []string) string {
	var named []string
	for _, file := range files[:min(len(files), teamOverlapNamed)] {
		named = append(named, fmt.Sprintf("%q", file))
	}
	list := strings.Join(named, ", ")
	if more := len(files) - len(named); more > 0 {
		list += fmt.Sprintf(" and %d more", more)
	}
	return list
}

// freshLocked keeps the files of a pair that were not warned about, and marks them.
func (h *teamHub) freshLocked(j *Job, a, b string, files []string) []string {
	j.mu.RLock()
	scope := j.RootSessionID + "\x00" + j.Caller + "\x00" + j.Sync.CommonDir
	j.mu.RUnlock()
	if h.st.Warned == nil {
		h.st.Warned = map[string]bool{}
	}
	var out []string
	for _, file := range files {
		key := scope + "\x00" + a + "\x00" + b + "\x00" + file
		if !h.st.Warned[key] {
			h.st.Warned[key] = true
			out = append(out, file)
		}
	}
	return out
}

func (h *teamHub) warn(sides, user []teamSide) {
	h.mu.Lock()
	var told []string
	for i, a := range sides {
		for _, b := range sides[i+1:] {
			common := slices.DeleteFunc(slices.Clone(a.files), func(file string) bool { return !slices.Contains(b.files, file) })
			if common = h.freshLocked(a.job, a.job.ID, b.job.ID, common); len(common) == 0 {
				continue
			}
			h.noticeLocked(a.job.ID, "%s also changes %s. Nothing is blocked; agree on who changes what, or expect a conflict.", peerOf(b.job).label(), fileList(common))
			h.noticeLocked(b.job.ID, "%s also changes %s. Nothing is blocked; agree on who changes what, or expect a conflict.", peerOf(a.job).label(), fileList(common))
			told = append(told, a.job.ID, b.job.ID)
		}
	}
	type note struct {
		job   *Job
		files []string
	}
	var notes []note
	for _, side := range user {
		files := h.freshLocked(side.job, teamUserSide, side.job.ID, side.files)
		if len(files) == 0 {
			continue
		}
		h.noticeLocked(side.job.ID, "the user's folder has uncommitted edits in %s, which you change too. Your work cannot see them and may conflict with them.", fileList(files))
		told = append(told, side.job.ID)
		notes = append(notes, note{side.job, files})
	}
	h.saveLocked()
	h.mu.Unlock()
	for _, id := range told {
		goSync(func() { h.pump(id) })
	}
	for _, n := range notes {
		peer := peerOf(n.job)
		id := teamID("tm_")
		n.job.mu.RLock()
		caller := n.job.Caller
		n.job.mu.RUnlock()
		h.store.teamToParent(peer, id, teamHeader+id+" from the Supervisor hub. Not written by the user or by an agent.]\n"+
			namesShownTo(caller, fmt.Sprintf("%s changes %s, which you have uncommitted edits in. Nothing is blocked; its landing may conflict.", peer.label(), fileList(n.files))))
	}
}
