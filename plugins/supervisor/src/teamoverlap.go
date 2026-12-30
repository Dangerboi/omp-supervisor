package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// The hub compares what the running jobs of one family and repository changed, and tells each side once
// about a file both work on. Nothing is blocked or landed by it.

var teamOverlapEvery = time.Minute

// teamFolderLimit bounds the reading of a folder, which holds the landing's place in line.
var teamFolderLimit = teamOverlapCall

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

// teamGroups are the synced jobs of one caller and repository, where there are at least two. Sessions
// do not separate them: two windows editing one repository are who most needs the warning.
func (s *JobStore) teamGroups() map[string][]*Job {
	groups := map[string][]*Job{}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.Status == "running" && j.Sync != nil && j.Sync.Proposal == nil && j.Backend == "" && j.Sync.Pending == nil {
			key := j.Caller + "\x00" + j.Sync.CommonDir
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
	root  string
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
		for _, j := range jobs {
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
				root, snapshot := j.Sync.Root, j.Sync.Base
				j.mu.RUnlock()
				sides = append(sides, teamSide{job: j, root: root, base: snapshot, files: files})
			}
		}
		var user []teamSide
		if len(sides) > 0 {
			jobs[0].mu.RLock()
			commonDir := jobs[0].Sync.CommonDir
			jobs[0].mu.RUnlock()
			// While one lands, the folder holds what the hub itself is moving: the folder is read
			// in the landing's place in line, so none starts meanwhile.
			if release, free := tryCommandSlot(landLine + commonDir); free {
				reading, cancel := context.WithTimeout(ctx, teamFolderLimit)
				user = userOverlaps(reading, h.unwarned(sides))
				cancel()
				release()
			}
		}
		h.warn(sides, user)
	}
}

// userOverlaps are, per job, the files it changes that the user has edited in the folder since the
// job's snapshot and not committed.
func userOverlaps(ctx context.Context, sides []teamSide) []teamSide {
	// Jobs can come from different worktrees; each is compared with the folder it came from.
	var out []teamSide
	for i, side := range sides {
		if !slices.ContainsFunc(sides[:i], func(other teamSide) bool { return other.root == side.root }) {
			from := slices.DeleteFunc(slices.Clone(sides), func(other teamSide) bool { return other.root != side.root })
			out = append(out, folderOverlaps(ctx, side.root, from)...)
		}
	}
	return out
}

func folderOverlaps(ctx context.Context, root string, sides []teamSide) []teamSide {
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
	// A file that is gone reads as "", like one the snapshot does not hold.
	now := map[string]string{}
	var regular []string
	for _, file := range files {
		info, err := os.Lstat(filepath.Join(root, file))
		switch {
		case err != nil:
		case info.Mode()&os.ModeSymlink != 0:
			// git holds a link's target, while hash-object of its path reads what it points to.
			target, err := os.Readlink(filepath.Join(root, file))
			if err == nil {
				var id strings.Builder
				if runGit(ctx, root, nil, strings.NewReader(target), &id, "hash-object", "--stdin") == nil {
					now[file] = strings.TrimSuffix(id.String(), "\n")
				}
			}
		case info.Mode().IsRegular():
			regular = append(regular, file)
		}
	}
	if len(regular) > 0 {
		ids, err := gitOutput(ctx, root, nil, append([]string{"hash-object", "--"}, regular...)...)
		if err == nil {
			for i, id := range strings.Split(ids, "\n") {
				now[regular[i]] = id
			}
		} else {
			if ctx.Err() != nil {
				log.Printf("the files in %s could not be read: %v", root, err)
				return nil
			}
			// One file that cannot be read fails them all, so each is read alone.
			for _, file := range regular {
				id, err := gitOutput(ctx, root, nil, "hash-object", "--", file)
				if err != nil {
					log.Printf("%s in %s could not be read: %v", file, root, err)
					id = before[file]
				}
				now[file] = id
			}
		}
	}
	return slices.DeleteFunc(files, func(file string) bool { return before[file] == now[file] })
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

// sessionName is what the session that started the job calls itself, if it is registered.
func sessionName(j *Job) string {
	j.mu.RLock()
	session := j.ParentSessionID
	j.mu.RUnlock()
	if session == "" || globalAgents == nil {
		return ""
	}
	ag := globalAgents.resolve(session, false)
	if ag == nil || ag.SessionID != session {
		return ""
	}
	return teamName(firstNonEmpty(ag.Name, ag.Title))
}

// otherJob names a job to another one, with its session when that is not the reader's own.
func otherJob(other, reader *Job) string {
	label := peerOf(other).label()
	other.mu.RLock()
	theirs := other.ParentSessionID
	other.mu.RUnlock()
	reader.mu.RLock()
	own := reader.ParentSessionID
	reader.mu.RUnlock()
	if name := sessionName(other); name != "" && theirs != own {
		return fmt.Sprintf("%s of session %q", label, name)
	}
	return label
}

// warnedKey names one warning: who was told, about whom, about which file.
func warnedKey(j *Job, other, file string) string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.Caller + "\x00" + j.Sync.CommonDir + "\x00" + j.ID + "\x00" + other + "\x00" + file
}

// freshLocked are the files j was not yet warned about.
func (h *teamHub) freshLocked(j *Job, other string, files []string) []string {
	return slices.DeleteFunc(slices.Clone(files), func(file string) bool { return h.st.Warned[warnedKey(j, other, file)] })
}

func (h *teamHub) markLocked(j *Job, other string, files []string) {
	if h.st.Warned == nil {
		h.st.Warned = map[string]bool{}
	}
	for _, file := range files {
		h.st.Warned[warnedKey(j, other, file)] = true
	}
}

// unwarned leaves out what a job was already told of the folder, so git is not asked about it again.
func (h *teamHub) unwarned(sides []teamSide) []teamSide {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := slices.Clone(sides)
	for i := range out {
		out[i].files = h.freshLocked(out[i].job, teamUserSide, out[i].files)
	}
	return out
}

func (h *teamHub) warn(sides, user []teamSide) {
	h.mu.Lock()
	changed := false
	// A warning counts as given only once it is queued: one that did not fit is given later.
	tell := func(to *Job, other string, files []string, format string, args ...any) bool {
		if len(files) == 0 || !h.noticeLocked(to.ID, format, args...) {
			return false
		}
		h.markLocked(to, other, files)
		changed = true
		return true
	}
	var told []string
	for i, a := range sides {
		for _, b := range sides[i+1:] {
			common := slices.DeleteFunc(slices.Clone(a.files), func(file string) bool { return !slices.Contains(b.files, file) })
			for _, pair := range [2][2]*Job{{a.job, b.job}, {b.job, a.job}} {
				to, other := pair[0], pair[1]
				fresh := h.freshLocked(to, other.ID, common)
				if tell(to, other.ID, fresh, "%s also changes %s. Nothing is blocked; expect a conflict unless one of you leaves it alone.", otherJob(other, to), fileList(fresh)) {
					told = append(told, to.ID)
				}
			}
		}
	}
	type note struct {
		job   *Job
		files []string
	}
	var notes []note
	for _, side := range user {
		folder := "the user's folder"
		if name := sessionName(side.job); name != "" {
			folder = fmt.Sprintf("the folder of session %q", name)
		}
		if tell(side.job, teamUserSide, side.files, "%s has uncommitted edits in %s, which you change too. Your work cannot see them and may conflict with them.", folder, fileList(side.files)) {
			told = append(told, side.job.ID)
			notes = append(notes, note{side.job, side.files})
		}
	}
	if changed {
		// A finished job is not warned again, so what it was told is forgotten.
		maps.DeleteFunc(h.st.Warned, func(key string, _ bool) bool {
			parts := strings.SplitN(key, "\x00", 4)
			j := h.store.get(parts[min(2, len(parts)-1)])
			if j == nil {
				return true
			}
			j.mu.RLock()
			defer j.mu.RUnlock()
			return j.Status != "running"
		})
		h.saveLocked()
	}
	h.mu.Unlock()
	for _, id := range told {
		goSync(func() { h.pump(id) })
	}
	for _, n := range notes {
		peer := peerOf(n.job)
		id := teamID("tm_")
		text := teamHeader + id + " from the Supervisor hub. Not written by the user or by an agent.]\n" +
			fmt.Sprintf("%s changes %s, which you have uncommitted edits in. Nothing is blocked; its landing may conflict.", peer.label(), fileList(n.files))
		h.store.teamToParent(peer, id, text, len(text))
	}
}
