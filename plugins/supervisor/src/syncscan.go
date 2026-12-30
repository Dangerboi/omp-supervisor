package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

var syncScanLimit = 3 * time.Minute

const (
	// A crash exits 1 or 2 and a wrong flag 126, so none of them reads as findings.
	gitleaksFoundExit = 42
	maxScanReport     = 4 << 20
	maxNamedFindings  = 10
	maxNamedBlobs     = 5
)

// checkSnapshotSafe refuses a snapshot that would send more new data than the repo allows, or a secret.
func checkSnapshotSafe(ctx context.Context, snap *repoSnapshot, cfg *repoConfig, allowLarge bool) error {
	if !allowLarge {
		if err := checkSnapshotSize(ctx, snap, cfg.MaxNewMB); err != nil {
			var large *tooLargeError
			// A landing has no way to be allowed: the advice is for a launch.
			if errors.As(err, &large) && snap.known == nil {
				return fmt.Errorf("%w\nAsk the user. Only after they agreed, launch again with sync.allow_large: true.", err)
			}
			return err
		}
	}
	if !cfg.SecretScan {
		return nil
	}
	return scanSnapshot(ctx, snap)
}

type sizedPath struct {
	path  string
	bytes int64
}

// checkSnapshotSize adds up the files in the commits no remote has. A repo without a remote-tracking
// branch would count its whole history that way, so there only what HEAD lacks counts.
func checkSnapshotSize(ctx context.Context, snap *repoSnapshot, maxMB int) error {
	env := append([]string{"GIT_NO_REPLACE_OBJECTS=1"}, snap.env...)
	remote, err := gitOutput(ctx, snap.Root, nil, "for-each-ref", "--count=1", "--format=x", "refs/remotes")
	if err != nil {
		return err
	}
	args := []string{"rev-list", "--objects", snap.Base, "--not"}
	switch {
	case remote != "":
		args = append(args, "--remotes")
	case snap.Head != "":
		args = append(args, snap.Head)
	}
	args = append(args, snap.known...)

	objects, objectsIn := io.Pipe()
	sizes, sizesIn := io.Pipe()
	defer sizes.Close()
	go func() {
		objectsIn.CloseWithError(runGit(ctx, snap.Root, env, nil, objectsIn, args...))
	}()
	go func() {
		err := runGit(ctx, snap.Root, env, objects, sizesIn, "cat-file", "--batch-check=%(objecttype) %(objectsize) %(rest)")
		objects.CloseWithError(err)
		sizesIn.CloseWithError(err)
	}()

	var total int64
	var biggest []sizedPath
	lines := bufio.NewScanner(sizes)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		rest, ok := strings.CutPrefix(lines.Text(), "blob ")
		if !ok {
			continue
		}
		size, path, _ := strings.Cut(rest, " ")
		n, err := strconv.ParseInt(size, 10, 64)
		if err != nil {
			return fmt.Errorf("cannot measure the snapshot: git reported the size %q", clipText(size, 40))
		}
		total += n
		biggest = keepBiggest(biggest, sizedPath{path, n})
	}
	if err := lines.Err(); err != nil {
		return fmt.Errorf("cannot measure the snapshot: %w", err)
	}
	if total <= int64(maxMB)<<20 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "the new files this job would send to the host add up to %s, over the limit of %d MB (max_new_mb), so nothing was sent. The biggest:", megabytes(total), maxMB)
	for _, file := range biggest {
		fmt.Fprintf(&b, "\n  %s (%s)", clipText(file.path, 200), megabytes(file.bytes))
	}
	return &tooLargeError{b.String()}
}

type tooLargeError struct{ message string }

func (e *tooLargeError) Error() string { return e.message }

// keepBiggest holds the largest paths seen, each once however many versions of it there are.
func keepBiggest(kept []sizedPath, file sizedPath) []sizedPath {
	if i := slices.IndexFunc(kept, func(k sizedPath) bool { return k.path == file.path }); i >= 0 {
		if kept[i].bytes >= file.bytes {
			return kept
		}
		kept = slices.Delete(kept, i, i+1)
	}
	at, _ := slices.BinarySearchFunc(kept, file.bytes, func(k sizedPath, n int64) int { return cmp.Compare(n, k.bytes) })
	if at >= maxNamedBlobs {
		return kept
	}
	kept = slices.Insert(kept, at, file)
	return kept[:min(len(kept), maxNamedBlobs)]
}

func megabytes(n int64) string {
	return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
}

// cappedBuffer keeps the first max bytes written to it. The buffer is not embedded: its ReadFrom
// would let a copy go around the cap.
type cappedBuffer struct {
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.buf.Write(p[:min(len(p), c.max-c.buf.Len())])
	return len(p), nil
}

// scanSnapshot runs gitleaks over the commits the job would bring to the host. Nothing gitleaks
// prints is put in an error, since its output can hold the secret.
func scanSnapshot(ctx context.Context, snap *repoSnapshot) error {
	const off = `or, if the user agrees, turn the scan off for this repo with "secret_scan": false in its entry of the private repos.json`
	bin := os.Getenv("SUPERVISOR_GITLEAKS")
	if bin == "" {
		var err error
		if bin, err = exec.LookPath("gitleaks"); err != nil {
			return fmt.Errorf("sync scans for secrets before anything is sent, and gitleaks is not installed: install it on the Supervisor host (https://github.com/gitleaks/gitleaks) or set SUPERVISOR_GITLEAKS to it, %s", off)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, syncScanLimit)
	defer cancel()
	// A merge shows no diff by default. remerge shows only what the merge itself added: what it
	// merged is scanned in its own commits, or is on a remote already.
	if err := runGitleaks(ctx, bin, off, snap, "--diff-merges=remerge"); err != nil {
		return err
	}
	// git has no remerge diff for an octopus merge and says so on stdout, which reads as clean.
	octopus, err := gitOutput(ctx, snap.Root, append([]string{"GIT_NO_REPLACE_OBJECTS=1"}, snap.env...), append([]string{"rev-list", "--min-parents=3", "--max-count=1", snap.Base, "--not", "--remotes"}, snap.known...)...)
	if err != nil || octopus == "" {
		return err
	}
	return runGitleaks(ctx, bin, off, snap, "--diff-merges=first-parent --min-parents=3")
}

func runGitleaks(ctx context.Context, bin, off string, snap *repoSnapshot, merges string) error {
	// A file marked binary or -diff shows no diff without --text. A conflicted file of a remerge
	// diff reaches gitleaks with its prefix still on, so the prefix is one no path starts with.
	logOpts := merges + " --text --no-textconv --no-ext-diff --no-color --no-show-signature -l0 --src-prefix=a/ --dst-prefix=./ " +
		strings.Join(append([]string{snap.Base, "--not", "--remotes"}, snap.known...), " ")
	cmd := exec.CommandContext(ctx, bin, "git", "--no-banner", "--no-color", "--log-level", "error", "--redact",
		"--exit-code", strconv.Itoa(gitleaksFoundExit), "--report-format", "json", "--report-path", "-", "--log-opts", logOpts, ".")
	// gitleaks looks for the ignore file from its working directory.
	cmd.Dir = snap.Root
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !gitLocalEnv[name] {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_NO_REPLACE_OBJECTS=1", "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0")
	cmd.Env = append(cmd.Env, snap.env...)
	report := &cappedBuffer{max: maxScanReport}
	var complained anyOutput
	cmd.Stdout, cmd.Stderr = report, &complained
	configureChildProcess(cmd)
	cmd.Cancel = func() error {
		killProcessGroup(cmd.Process.Pid)
		return nil
	}
	cmd.WaitDelay = 5 * time.Second

	err := cmd.Run()
	failed := func(why string) error {
		return fmt.Errorf("the secret scan failed, so nothing was sent: %s. Run `gitleaks git` in %s to see why, install a working gitleaks (or point SUPERVISOR_GITLEAKS at one), %s", why, snap.Root, off)
	}
	switch {
	case ctx.Err() != nil:
		return failed(fmt.Sprintf("gitleaks did not finish within %s", syncScanLimit))
	case err == nil && !bool(complained):
		return nil
	// gitleaks exits 0 when the git log it reads fails, and only says so on stderr.
	case err == nil:
		return failed("gitleaks reported an error although it exited as if clean (a git older than 2.36 cannot show what a merge added)")
	case cmd.ProcessState == nil:
		return failed(fmt.Sprintf("gitleaks could not be run (%v)", err))
	case cmd.ProcessState.ExitCode() != gitleaksFoundExit:
		return failed(fmt.Sprintf("gitleaks ended with %s", cmd.ProcessState))
	}
	return secretsFound(report.buf.Bytes(), snap.Base, failed)
}

func secretsFound(report []byte, base string, failed func(string) error) error {
	var named strings.Builder
	total := 0
	decoder := json.NewDecoder(bytes.NewReader(report))
	if _, err := decoder.Token(); err == nil {
		for decoder.More() {
			var finding struct {
				RuleID, File, Commit string
				StartLine            int
			}
			if decoder.Decode(&finding) != nil {
				break
			}
			if total++; total > maxNamedFindings {
				continue
			}
			file, conflicted := strings.CutPrefix(finding.File, "./")
			fmt.Fprintf(&named, "\n  %s:%d (%s)", clipText(file, 200), finding.StartLine, clipText(finding.RuleID, 80))
			if finding.Commit != base && isObjectID(finding.Commit) {
				fmt.Fprintf(&named, " in commit %s", finding.Commit[:8])
			}
			if conflicted {
				fmt.Fprintf(&named, ", added while resolving a merge conflict: .gitleaksignore knows it as ./%s:%s:%d", clipText(file, 200), clipText(finding.RuleID, 80), finding.StartLine)
			}
		}
	}
	if total == 0 {
		return failed("gitleaks reported findings but no readable report")
	}
	if total > maxNamedFindings {
		fmt.Fprintf(&named, "\n  and %d more", total-maxNamedFindings)
	}
	return fmt.Errorf("gitleaks found secrets in what this job would send to the host, so nothing was sent:%s\nRemove each one; for one in an earlier commit, rewrite that commit (amend or rebase). If it is not a secret, add `path:rule:line` to .gitleaksignore. Then launch again.", named.String())
}
