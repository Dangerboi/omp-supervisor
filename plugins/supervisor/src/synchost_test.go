package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

type syncTestHost struct{ Alias, Home, Dir string }

// writeFake writes an executable script. A JavaScript fake runs on bun where there is one: it starts
// several times faster than node, and a test starts dozens of them.
func writeFake(t *testing.T, path, script string) {
	t.Helper()
	if rest, ok := strings.CutPrefix(script, "#!/usr/bin/env node\n"); ok {
		if bun, err := exec.LookPath("bun"); err == nil {
			script = "#!" + bun + "\n" + rest
		}
	}
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
}

// installFakeSSH puts a shell script named ssh first on PATH.
func installFakeSSH(t *testing.T, dir, script string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fake ssh is a POSIX shell script")
	}
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte("#!/bin/sh\n"+script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// newSyncTestHost runs the real launcher behind a fake ssh. The launcher sees only the environment
// given here, under its own HOME.
func newSyncTestHost(t *testing.T, omp string) *syncTestHost {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	launcher, err := filepath.Abs(filepath.Join("client", "omp-rpc-host.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	host := &syncTestHost{Alias: "sync-host", Home: t.TempDir(), Dir: t.TempDir()}
	words := []string{"exec", "env", "-i"}
	for _, pair := range []string{
		"HOME=" + host.Home, "OMP_BIN=" + omp, "PATH=" + os.Getenv("PATH"),
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "OMP_SUPERVISOR_LOAD_MS=100",
		"GIT_AUTHOR_NAME=host", "GIT_AUTHOR_EMAIL=host@example.invalid",
		"GIT_COMMITTER_NAME=host", "GIT_COMMITTER_EMAIL=host@example.invalid",
	} {
		words = append(words, shellQuote(pair))
	}
	words = append(words, shellQuote(node), shellQuote(launcher))
	installFakeSSH(t, host.Dir, "cd "+shellQuote(host.Home)+" || exit 1\n"+strings.Join(words, " ")+"\n")
	machines := filepath.Join(host.Dir, "machines.json")
	config, err := json.Marshal(map[string]remoteMachine{host.Alias: {SSHHost: host.Alias, Command: "omp-rpc-host", Home: host.Home}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(machines, config, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", machines)
	return host
}

func scriptedHost(t *testing.T, script string) *remoteMachine {
	t.Helper()
	installFakeSSH(t, t.TempDir(), script)
	return &remoteMachine{SSHHost: "scripted", Command: "node /home/scripted/.omp/agent/omp-rpc-host.mjs", Home: "/home/scripted"}
}

func hostTestContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func TestSyncHostRoundTripBringsTheHostsEditBack(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SUPERVISOR_DATA_DIR", t.TempDir())
	repo := newTestRepo(t)
	omp, err := exec.LookPath("false")
	if err != nil {
		t.Skip("no false binary to stand in for omp")
	}
	host := newSyncTestHost(t, omp)
	ctx := hostTestContext(t)
	target, err := resolveRemoteMachine(host.Alias)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := probeHost(ctx, host.Alias, target); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "uncommitted.txt"), []byte("from the caller\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	const jobID, repoKey = "sub_roundtrip", "repo-roundtrip"
	snap, err := takeSnapshot(ctx, repo, jobID, false)
	if err == nil {
		err = snap.keep(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	have, err := hostSyncHave(ctx, target, repoKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(have) != 0 {
		t.Fatalf("a new host holds %v", have)
	}
	hub, err := hubID()
	if err != nil {
		t.Fatal(err)
	}
	checkout, err := hostSyncReceive(ctx, target,
		syncReceive{RepoKey: repoKey, JobID: jobID, HubID: hub, Base: snap.Base, Branch: snap.Branch, Subdir: snap.Subdir},
		func(w io.Writer) error { return writeBundle(ctx, snap.Root, jobID, snap.Base, have, w) })
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(checkout.CWD, "uncommitted.txt")); err != nil || string(got) != "from the caller\n" {
		t.Fatalf("the checkout lacks the uncommitted file: %q, %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(checkout.CWD, "agent.txt"), []byte("from the host\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	branch := ""
	collected, err := hostSyncCollect(ctx, target, repoKey, jobID, snap.Base, func(c hostCollected, bundle io.Reader) error {
		var err error
		branch, err = fetchResult(ctx, snap.Root, jobID, c.Commit, c.Extras, bundle)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if !collected.Changed || !collected.CommittedLeftovers || branch == "" {
		t.Fatalf("collected %+v onto branch %q", collected, branch)
	}
	got, err := exec.CommandContext(ctx, "git", "-C", repo, "show", branch+":agent.txt").CombinedOutput()
	if err != nil || string(got) != "from the host\n" {
		t.Fatalf("the branch lacks the host's file: %q, %v", got, err)
	}
	if err := hostSyncRemove(ctx, target, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(checkout.Checkout); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the checkout is still there: %v", err)
	}
}

func TestProbeHostNamesTheUpdateForAnOldLauncher(t *testing.T) {
	target := scriptedHost(t, "cat >/dev/null\necho 'Remote launch rejected: Invalid cwd' >&2\nexit 1\n")
	_, err := probeHost(hostTestContext(t), "old-box", target)
	var refused *hostError
	if !errors.As(err, &refused) || refused.Code != "old_launcher" {
		t.Fatalf("got %v", err)
	}
	if !strings.Contains(refused.Message, "/supervisor target add old-box scripted") {
		t.Fatalf("the message does not name the update command: %s", refused.Message)
	}
}

func TestHostRefusalEndsAStillRunningUpload(t *testing.T) {
	target := scriptedHost(t, "read -r line\necho '{\"type\":\"error\",\"op\":\"sync_receive\",\"code\":\"disk_full\",\"message\":\"no space left\"}'\nsleep 600\n")
	ctx := hostTestContext(t)
	start := time.Now()
	_, err := hostSyncReceive(ctx, target, syncReceive{}, func(w io.Writer) error {
		_, err := w.Write(make([]byte, 8<<20))
		return err
	})
	var refused *hostError
	if !errors.As(err, &refused) || refused.Code != "disk_full" || ctx.Err() != nil {
		t.Fatalf("got %v (context: %v)", err, ctx.Err())
	}
	// Later than this, only the grace timer for a lingering host ended it.
	if elapsed := time.Since(start); elapsed >= hostExitGrace {
		t.Fatalf("the refusal took %v to end the upload", elapsed)
	}
}

func TestSyncCollectReportsATruncatedStream(t *testing.T) {
	t.Setenv("SUPERVISOR_DATA_DIR", t.TempDir())
	target := scriptedHost(t, "cat >/dev/null\necho '{\"commit\":\"0123456789012345678901234567890123456789\",\"changed\":true,\"bytes\":100}'\nprintf short\n")
	var readErr error
	_, err := hostSyncCollect(hostTestContext(t), target, "repo", "job", "base", func(_ hostCollected, r io.Reader) error {
		_, readErr = io.ReadAll(r)
		return nil
	})
	var unreachable *hostUnreachable
	if !errors.As(err, &unreachable) || !errors.Is(readErr, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v; the consumer read %v", err, readErr)
	}
}

func TestCancellingAnUploadEndsTheWholeProcessGroup(t *testing.T) {
	pids := filepath.Join(t.TempDir(), "pids")
	target := scriptedHost(t, "read -r line\nsleep 600 &\necho $$ $! > "+shellQuote(pids)+"\ncat >/dev/null\nwait\n")
	ctx, cancel := context.WithCancel(hostTestContext(t))
	defer cancel()
	var started []int
	_, err := hostSyncReceive(ctx, target, syncReceive{}, func(w io.Writer) error {
		// More than the pipe holds, so the script has recorded its processes once this returns.
		if _, err := w.Write(make([]byte, 1<<20)); err != nil {
			return err
		}
		data, err := os.ReadFile(pids)
		if err != nil {
			return err
		}
		for _, field := range strings.Fields(string(data)) {
			pid, err := strconv.Atoi(field)
			if err != nil {
				return err
			}
			started = append(started, pid)
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if len(started) != 2 {
		t.Fatalf("the script recorded %v", started)
	}
	deadline := time.After(3 * time.Second)
	for _, pid := range started {
		for isProcessAlive(pid) {
			select {
			case <-deadline:
				t.Fatalf("process %d outlived the cancelled call", pid)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}
