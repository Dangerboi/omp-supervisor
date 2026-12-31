package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writePrivateRepos(t *testing.T, entries map[string]any) string {
	t.Helper()
	data, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "repos.json")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REPOS_FILE", file)
	return file
}

func TestRepoConfigMergesPrivateOverCommitted(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, committedConfigName, `{"setup":"committed setup","check":{"linux":"committed linux","default":"committed other"},"needs":["docker"],"env_file":"committed.env","max_new_mb":7}`)
	commitAll(t, repo, "config")
	// What is on disk but not in the snapshot commit does not count.
	writeRepoFile(t, repo, committedConfigName, `{"setup":"from the disk"}`)
	snap := mustSnapshot(t, repo, "job-config", true)

	writePrivateRepos(t, map[string]any{repo: map[string]any{"enabled": true}})
	got, err := loadRepoConfig(context.Background(), snap, "linux")
	if err != nil {
		t.Fatal(err)
	}
	want := &repoConfig{
		Setup: "committed setup", Check: "committed linux", EnvFile: "committed.env", Needs: []string{"docker"},
		SecretScan: true, MaxNewMB: 7,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("committed only: %+v", got)
	}
	if got, err = loadRepoConfig(context.Background(), snap, "win32"); err != nil || got.Check != "committed other" {
		t.Fatalf("default command: %+v %v", got, err)
	}

	writePrivateRepos(t, map[string]any{repo: map[string]any{
		"enabled": true, "setup": map[string]any{"win32": "private win", "default": "private setup"}, "check": "",
		"needs": []string{}, "env_file": "~/private.env", "secret_scan": false, "max_new_mb": 500,
	}})
	got, err = loadRepoConfig(context.Background(), snap, "darwin")
	if err != nil {
		t.Fatal(err)
	}
	want = &repoConfig{Setup: "private setup", EnvFile: "~/private.env", Needs: []string{}, MaxNewMB: 500}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("private over committed: %+v", got)
	}
}

func TestRepoConfigEntryCoversLinkedWorktrees(t *testing.T) {
	repo := newTestRepo(t)
	worktree := filepath.Join(filepath.Dir(initTestRepo(t)), "linked")
	syncRepoGit(t, repo, "worktree", "add", "-q", "-b", "other", worktree)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(repo, link); err != nil {
		t.Skip(err)
	}
	writePrivateRepos(t, map[string]any{link: map[string]any{"enabled": true, "setup": "shared"}})
	got, err := loadRepoConfig(context.Background(), mustSnapshot(t, worktree, "job-linked", true), "linux")
	if err != nil || got.Setup != "shared" {
		t.Fatalf("linked worktree: %+v %v", got, err)
	}
}

func TestAnOvnfsCheckoutGoesByTheEntryOfItsFolder(t *testing.T) {
	source, dir := newTestRepo(t), t.TempDir()
	checkout, gitDir := filepath.Join(dir, "checkouts", "fix"), filepath.Join(dir, "state", "git", "fix")
	if err := os.MkdirAll(filepath.Dir(gitDir), 0o755); err != nil {
		t.Fatal(err)
	}
	syncRepoGit(t, source, "clone", "-q", "--separate-git-dir="+gitDir, source, checkout)
	syncRepoGit(t, checkout, "config", "ovnfs.checkout", "fix")
	copied := filepath.Join(dir, "copied")
	if err := os.CopyFS(copied, os.DirFS(gitDir)); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "bin")
	ovnfs := func(script string) {
		t.Helper()
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bin, "ovnfs"), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	listing := func(source string) string {
		list, _ := json.Marshal(map[string]any{"checkouts": []any{
			map[string]any{"name": "other", "path": dir, "source": dir}, map[string]any{"name": "fix", "path": checkout, "source": source},
		}})
		return `[ "$*" = "--json ls" ] && echo '` + string(list) + `'`
	}
	writePrivateRepos(t, map[string]any{source: map[string]any{"enabled": true, "setup": "shared"}})

	ovnfs(listing(source))
	got, err := loadRepoConfig(context.Background(), mustSnapshot(t, checkout, "job-checkout", true), "linux")
	if err != nil || got.Setup != "shared" {
		t.Fatalf("checkout: %+v %v", got, err)
	}
	if name, err := editRepoEntry(gitDir, func(_ *configKeys, entry map[string]json.RawMessage) (bool, error) {
		return true, setEntryKey(entry, "check", "make")
	}); err != nil || name != source {
		t.Fatalf("entry %q %v", name, err)
	}
	if keys, err := enabledEntry(filepath.Join(source, ".git")); err != nil || keys.check == nil {
		t.Fatalf("the folder's entry: %+v %v", keys, err)
	}

	for name, c := range map[string]struct{ script, gitDir, want string }{
		"a copy of its git directory": {listing(source), copied, "ovnfs has no checkout"},
		"opened on another machine":   {listing(""), gitDir, "ovnfs has no checkout"},
		"removed":                     {`echo '{"checkouts":[]}'`, gitDir, "ovnfs has no checkout"},
		"ovnfs does not answer":       {"exit 1", gitDir, "ovnfs ls"},
		"its folder is not turned on": {listing(newTestRepo(t)), gitDir, "sync is not turned on"},
		"its folder is no repository": {listing(dir), gitDir, "could not be told"},
	} {
		ovnfs(c.script)
		if _, err := enabledEntry(c.gitDir); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestRepoConfigRefusesBadFilesNamingFileAndKey(t *testing.T) {
	repo := newTestRepo(t)
	entry := func(body string) string {
		key, _ := json.Marshal(repo)
		return "{" + string(key) + ":" + body + "}"
	}
	for name, c := range map[string]struct {
		private, committed string
		want               []string
	}{
		"not JSON":              {private: `{`, want: []string{"repos.json", "not a JSON object"}},
		"relative folder":       {private: `{"repo":{}}`, want: []string{`"repo"`, "absolute"}},
		"entry not an object":   {private: entry(`true`), want: []string{repo, "JSON object"}},
		"unknown key":           {private: entry(`{"enabled":true,"setpu":"x"}`), want: []string{repo, `unknown key "setpu"`}},
		"enabled as text":       {private: entry(`{"enabled":"yes"}`), want: []string{repo, `"enabled"`, "true or false"}},
		"null setup":            {private: entry(`{"enabled":true,"setup":null}`), want: []string{`"setup"`}},
		"unknown platform":      {private: entry(`{"enabled":true,"check":{"windows":"x"}}`), want: []string{`"check"`, `"windows"`}},
		"platform not text":     {private: entry(`{"enabled":true,"setup":{"linux":1}}`), want: []string{`"setup"`, "linux"}},
		"needs as text":         {private: entry(`{"enabled":true,"needs":"docker"}`), want: []string{`"needs"`}},
		"env_file as number":    {private: entry(`{"enabled":true,"env_file":1}`), want: []string{`"env_file"`}},
		"size zero":             {private: entry(`{"enabled":true,"max_new_mb":0}`), want: []string{`"max_new_mb"`}},
		"two names of one repo": {private: entry(`{"enabled":true},` + mustJSON(repo+"/") + `:{}`), want: []string{"both name"}},
		"another repo's entry":  {private: entry(`{"enabled":true},"/elsewhere":{"setpu":"x"}`), want: []string{`"/elsewhere"`, `unknown key "setpu"`}},

		"protected as text":        {private: entry(`{"enabled":true,"protected":"main"}`), want: []string{`"protected"`, "a list of branch names"}},
		"protected without a name": {private: entry(`{"enabled":true,"protected":[""]}`), want: []string{`"protected"`, "a list of branch names"}},
		"protected as a ref":       {private: entry(`{"enabled":true,"protected":["refs/heads/main"]}`), want: []string{`"protected"`, "without refs/heads/"}},
		"protected as a pattern":   {private: entry(`{"enabled":true,"protected":["main","release/*"]}`), want: []string{`"protected"`, "without patterns"}},
		"committed protected":      {committed: `{"protected":["main"]}`, want: []string{committedConfigName, `"protected"`, "private"}},
		"host copies as text":      {private: entry(`{"enabled":true,"host_copies":"/code/repo"}`), want: []string{repo, `"host_copies"`, "machine"}},
		"empty host copy":          {private: entry(`{"enabled":true,"host_copies":{"vm":""}}`), want: []string{`"host_copies"`}},

		"committed host copies": {committed: `{"host_copies":{"vm":"/code/repo"}}`, want: []string{committedConfigName, `"host_copies"`, "private"}},
		"committed not JSON":    {committed: `nope`, want: []string{committedConfigName, "not valid JSON"}},
		"committed enables":     {committed: `{"enabled":true}`, want: []string{committedConfigName, `"enabled"`}},
		"committed stops scan":  {committed: `{"secret_scan":false}`, want: []string{committedConfigName, `"secret_scan"`}},
		"committed unknown key": {committed: `{"after":"x"}`, want: []string{committedConfigName, `unknown key "after"`}},
		"committed wrong type":  {committed: `{"max_new_mb":"9"}`, want: []string{committedConfigName, `"max_new_mb"`}},
	} {
		t.Run(name, func(t *testing.T) {
			if c.private == "" {
				c.private = entry(`{"enabled":true}`)
			}
			file := filepath.Join(t.TempDir(), "repos.json")
			if err := os.WriteFile(file, []byte(c.private), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("SUPERVISOR_REPOS_FILE", file)
			os.Remove(filepath.Join(repo, committedConfigName))
			if c.committed != "" {
				writeRepoFile(t, repo, committedConfigName, c.committed)
			}
			_, err := loadRepoConfig(context.Background(), mustSnapshot(t, repo, "job-bad", false), "linux")
			if err == nil {
				t.Fatal("accepted")
			}
			for _, want := range c.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q does not name %q", err, want)
				}
			}
		})
	}
}

func mustJSON(value string) string {
	data, _ := json.Marshal(value)
	return string(data)
}

func TestSyncIsOffUntilThePrivateFileTurnsTheRepoOn(t *testing.T) {
	e := newSyncEnv(t)
	writeRepoFile(t, e.repo, committedConfigName, `{"setup":"echo ran > \"$HOME/committed-ran\""}`)
	commitAll(t, e.repo, "config")
	for name, entries := range map[string]map[string]any{
		"no file entry": {},
		"turned off":    {e.repo: map[string]any{"enabled": false}},
		"no enabled":    {e.repo: map[string]any{"setup": "true"}},
	} {
		file := writePrivateRepos(t, entries)
		res, out := callTool(t, handleRun, e.args("x"))
		message, _ := out["__error_text"].(string)
		if !res.IsError || !strings.Contains(message, "not turned on") || !strings.Contains(message, "enabled") || !strings.Contains(message, filepath.Base(file)) {
			t.Errorf("%s: %v", name, out)
		}
	}
	if got := e.refs("refs/omp-supervisor/"); got != "" || len(globalStore.jobs) != 0 || e.ops("sync_receive") != 0 || e.ops("exec") != 0 {
		t.Fatalf("a refused launch left refs %q or %d jobs", got, len(globalStore.jobs))
	}
}
