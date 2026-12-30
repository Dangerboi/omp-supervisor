package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// agentFakeHead makes a host's fake omp answer `models --json`, record the flags an agent reaches it
// through, and refuse a tool it does not know as omp does.
const agentFakeHead = `#!/usr/bin/env node
if (process.argv[2] === "models") {
  process.stdout.write(JSON.stringify({ models: ["anthropic/claude-haiku-5-5", "openai/gpt-test"].map(selector => ({ selector })) }));
  process.exit(0);
}
if (process.argv.includes("--mode=rpc")) {
  const fs = require("fs"), flags = process.argv.slice(2);
  const value = name => flags.find(flag => flag.startsWith(name))?.slice(name.length) ?? "";
  const read = name => value(name) && fs.readFileSync(value(name), "utf8");
  if (value("--tools=").split(",").includes("nosuch")) {
    process.stderr.write("Error: Unknown tool in --tools: nosuch.\n");
    process.exit(2);
  }
  globalThis.appended = read("--append-system-prompt=");
  fs.appendFileSync(RECORD, JSON.stringify({ tools: value("--tools="), model: value("--model="), thinking: value("--thinking="),
    prompt: globalThis.appended, config: read("--config="), file: value("--append-system-prompt=") }) + "\n");
}
`

type agentOmp struct {
	Tools, Model, Thinking, Prompt, Config, File string
}

// runAgentOmp puts fake, behind agentFakeHead, on env's host and gives this machine a login for the two
// models.
func runAgentOmp(t *testing.T, env *syncEnv, fake string) func() []agentOmp {
	t.Helper()
	oldLoad := loadMachineModels
	forget := func() {
		machineModelsMu.Lock()
		machineModelsCache = map[string]machineModelsEntry{}
		machineModelsMu.Unlock()
	}
	forget()
	loadMachineModels = func(_ context.Context, target *remoteMachine, _ bool) (machineModels, error) {
		models := machineModels{Roles: map[string]string{}, FallbackChains: map[string][]string{}}
		if target != nil {
			models.Catalog = []ompModel{{Selector: accessModel}}
		}
		return models, nil
	}
	t.Cleanup(func() {
		env.drain()
		env.awaitTasks()
		loadMachineModels = oldLoad
		forget()
	})
	recorded := filepath.Join(env.host.Dir, "agent-omps.jsonl")
	record, _ := json.Marshal(recorded)
	// get_state of the real omp answers with its system prompt.
	fake = strings.Replace(fake, "queuedMessageCount: 0 };", "queuedMessageCount: 0, systemPrompt: [\"base\", globalThis.appended] };", 1)
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, strings.Replace(agentFakeHead, "RECORD", string(record), 1)+strings.TrimPrefix(fake, "#!/usr/bin/env node\n"))
	onHost(t, env, `'OMP_BIN=[^']*'`, shellQuote("OMP_BIN="+omp))
	return func() []agentOmp { return jsonLines[agentOmp](t, recorded) }
}

// onHost rewrites the command the fake ssh runs on the host.
func onHost(t *testing.T, env *syncEnv, pattern, replacement string) {
	t.Helper()
	path := filepath.Join(env.host.Dir, "ssh.real")
	script, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, regexp.MustCompile(pattern).ReplaceAllLiteral(script, []byte(replacement)), 0700); err != nil {
		t.Fatal(err)
	}
}

func agentLaunch(e *syncEnv, prompt string, agent map[string]any) map[string]any {
	args := e.args(prompt)
	args["sync"] = map[string]any{"agent": agent}
	return args
}

func startAgentJob(t *testing.T, e *syncEnv, args map[string]any) *Job {
	t.Helper()
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	return e.job(receipt)
}

func filesHolding(t *testing.T, text string, roots ...string) []string {
	t.Helper()
	var out []string
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			if data, err := readMaybeGzipped(path); err == nil && strings.Contains(string(data), text) {
				out = append(out, path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

const noSpawnConfig = `"task":{"maxRecursionDepth":0}`

func TestAgentReachesTheHostsOmp(t *testing.T) {
	e := newSyncEnv(t)
	omps := runAgentOmp(t, e, syncFakeOmp)
	// Larger than the launch line may be.
	prompt := "You are the helper. " + strings.Repeat("AGENTMARK ", 20000)
	args := agentLaunch(e, "hello", map[string]any{
		"name": "helper", "system_prompt": prompt, "model": accessTask, "thinking": "low",
		"tools": []any{"read", "bash", "task", "wait"}, "spawns": []any{}, "omp_version": "19.0.1",
	})
	args["tools"] = []any{"bash", "read", "task", "edit"}
	job := startAgentJob(t, e, args)
	result := e.final(job)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	got := omps()
	if len(got) != 1 {
		t.Fatalf("omps: %d", len(got))
	}
	if got[0].Prompt != prompt {
		t.Errorf("the host's omp got %d bytes of the prompt, want %d", len(got[0].Prompt), len(prompt))
	}
	if got[0].Tools != "read,bash" || got[0].Model != accessTask || got[0].Thinking != "low" || !strings.Contains(got[0].Config, noSpawnConfig) {
		t.Errorf("omp was started with tools=%q model=%q thinking=%q config=%s", got[0].Tools, got[0].Model, got[0].Thinking, got[0].Config)
	}
	for _, setting := range []string{`"goal":{"enabled":false}`, `"dev":{"autoqa":false}`} {
		if !strings.Contains(got[0].Config, setting) {
			t.Errorf("a restricted agent keeps a tool of omp's own, no %s: %s", setting, got[0].Config)
		}
	}
	if _, err := os.Stat(got[0].File); !os.IsNotExist(err) {
		t.Errorf("the prompt is still in the launch folder: %v", err)
	}
	view := syncOf(t, result)
	if view["agent"] != "helper" {
		t.Errorf("status does not name the agent: %v", view)
	}
	if warnings := fmt.Sprint(view["warnings"]); !strings.Contains(warnings, "0.0.0") || !strings.Contains(warnings, "19.0.1") {
		t.Errorf("no warning for the other omp version: %s", warnings)
	}
	e.awaitTasks()
	encoded, _ := json.Marshal(result)
	_, events := callTool(t, handleEvents, map[string]any{"job_id": job.ID})
	seen, _ := json.Marshal(events)
	if bytes.Contains(encoded, []byte("AGENTMARK")) || bytes.Contains(seen, []byte("AGENTMARK")) {
		t.Error("result or events hold the prompt")
	}
	kept := agentPromptPath(job.ID)
	if found := filesHolding(t, "AGENTMARK", syncDataDir(), filepath.Dir(job.LogPath)); !slices.Equal(found, []string{kept}) {
		t.Errorf("files of the hub holding the prompt: %v, want only %s", found, kept)
	}
	if info, err := os.Stat(kept); err != nil || info.Mode().Perm() != 0600 {
		t.Errorf("the hub's copy: %v %v", info, err)
	}
	_, capabilities := callTool(t, handleCapabilities, nil)
	if run, _ := capabilities["operations"].(map[string]any)["run"].(map[string]any); run["sync_agent"] != true {
		t.Errorf("capabilities do not report sync_agent: %v", capabilities)
	}
}

func TestAgentStaysThroughReconnectContinuationAndQuotaResume(t *testing.T) {
	e := newReconnectEnv(t)
	omps := runAgentOmp(t, e.syncEnv, reconnectFakeOmp)
	args := agentLaunch(e.syncEnv, "[hold]", map[string]any{
		"name": "helper", "system_prompt": "the same every time", "model": accessTask, "thinking": "low",
		"tools": []any{"read", "bash"},
	})
	job := startAgentJob(t, e.syncEnv, args)
	e.ready(job, 1)
	e.flag("release")
	e.lose("")
	if result := e.final(job); result["status"] != "done" {
		t.Fatalf("after the reconnect: %v", result)
	}

	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[quota-wait]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	e.ready(next, 3)
	e.lose("")
	e.until("the quota pause", func() bool {
		next.mu.RLock()
		defer next.mu.RUnlock()
		return next.quotaPausedLocked() && next.monitorDone == nil
	})
	globalStore.resumeAfterQuota(next)
	result := e.final(next)
	if result["status"] != "done" || syncOf(t, result)["agent"] != "helper" {
		t.Fatalf("after the quota resume: %v", result)
	}

	got := omps()
	if len(got) != 4 {
		t.Fatalf("omps: %d, want a start, a reconnect, a continuation and a quota resume", len(got))
	}
	for i, omp := range got {
		if omp.Prompt != "the same every time" || omp.Tools != "read,bash" || omp.Model != accessTask || omp.Thinking != "low" || !strings.Contains(omp.Config, noSpawnConfig) {
			t.Errorf("start %d: %+v", i+1, omp)
		}
	}
}

func TestCallModelAndThinkingWinOverTheAgents(t *testing.T) {
	e := newSyncEnv(t)
	omps := runAgentOmp(t, e, syncFakeOmp)
	for i, tc := range []struct {
		name, model, thinking, agentThinking, wantModel, wantThinking string
	}{
		{"the agent's own", "", "", "low", accessTask, "low"},
		{"the call's model", accessModel, "", "low", accessModel, "low"},
		{"the call's model with a level", accessModel + ":high", "", "low", accessModel, "high"},
		{"the call's thinking", "", "off", "low", accessTask, "off"},
		{"inherit", "", "", "inherit", accessTask, ""},
	} {
		args := agentLaunch(e, "hello", map[string]any{"name": "helper", "model": accessTask, "thinking": tc.agentThinking})
		if tc.model != "" {
			args["model"] = tc.model
		}
		if tc.thinking != "" {
			args["thinking"] = tc.thinking
		}
		e.final(startAgentJob(t, e, args))
		got := omps()
		if len(got) != i+1 {
			t.Fatalf("%s: omps: %d", tc.name, len(got))
		}
		if got[i].Model != tc.wantModel || got[i].Thinking != tc.wantThinking {
			t.Errorf("%s: model=%q thinking=%q, want %q %q", tc.name, got[i].Model, got[i].Thinking, tc.wantModel, tc.wantThinking)
		}
	}
}

func TestAgentLaunchIsRefusedBeforeTheSnapshot(t *testing.T) {
	e := newSyncEnv(t)
	runAgentOmp(t, e, syncFakeOmp)
	for _, tc := range []struct {
		name  string
		agent map[string]any
		tools []any
		want  string
	}{
		{"a model neither side serves", map[string]any{"name": "helper", "model": "nologin/model"}, nil, "omp login nologin"},
		{"no tool left", map[string]any{"name": "helper", "tools": []any{"read"}}, []any{"bash"}, "would get no tool"},
		{"only task and no spawns", map[string]any{"name": "helper", "tools": []any{"task"}}, nil, "would get no tool"},
		{"an empty tool list", map[string]any{"name": "helper", "tools": []any{}}, nil, "would get no tool"},
		{"an unknown field", map[string]any{"name": "helper", "mcp": []any{"docs"}}, nil, `no field "mcp"`},
		{"a prompt over the limit", map[string]any{"name": "helper", "system_prompt": strings.Repeat("x", agentPromptLimit+1)}, nil, "over the limit"},
		{"a tool name with a flag in it", map[string]any{"name": "helper", "tools": []any{"read,bash"}}, nil, "invalid tool name"},
		{"an unknown level", map[string]any{"name": "helper", "thinking": "huge"}, nil, "not a thinking level"},
	} {
		args := agentLaunch(e, "hello", tc.agent)
		if tc.tools != nil {
			args["tools"] = tc.tools
		}
		res, receipt := callTool(t, handleRun, args)
		message, _ := receipt["__error_text"].(string)
		if !res.IsError || !strings.Contains(message, tc.want) {
			t.Errorf("%s: %v, want a refusal with %q", tc.name, receipt, tc.want)
		}
	}
	if refs := e.refs("refs/omp-supervisor/"); refs != "" {
		t.Errorf("a snapshot was taken: %s", refs)
	}
	if e.ops("sync_receive") != 0 || e.ops("agent_prompt") != 0 {
		t.Errorf("something was sent: %d, %d", e.ops("sync_receive"), e.ops("agent_prompt"))
	}
}

func TestAgentToolsStayWithinTheMachinesCap(t *testing.T) {
	e := newSyncEnv(t)
	omps := runAgentOmp(t, e, syncFakeOmp)
	config, _ := json.Marshal(map[string]any{e.host.Alias: map[string]any{
		"sshHost": e.host.Alias, "command": "omp-rpc-host", "home": e.host.Home, "policy": map[string]any{"tools": []string{"read", "grep", "task"}},
	}})
	if err := os.WriteFile(filepath.Join(e.host.Dir, "machines.json"), config, 0600); err != nil {
		t.Fatal(err)
	}
	e.final(startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "helper", "tools": []any{"bash", "read"}})))
	e.final(startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "helper"})))
	got := omps()
	if len(got) != 2 || got[0].Tools != "read" || got[1].Tools != "read,grep" {
		t.Fatalf("omps: %+v", got)
	}
}

func TestAgentSearchToolsAreTurnedOnWhenListed(t *testing.T) {
	e := newSyncEnv(t)
	omps := runAgentOmp(t, e, syncFakeOmp)
	e.final(startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "scout", "tools": []any{"read", "find", "ast_grep"}})))
	e.final(startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "plain", "tools": []any{"read"}})))
	got := omps()
	if len(got) != 2 {
		t.Fatalf("omps: %+v", got)
	}
	for _, setting := range []string{`"astGrep":{"enabled":true}`, `"find":{"enabled":"on"}`} {
		if !strings.Contains(got[0].Config, setting) || strings.Contains(got[1].Config, setting) {
			t.Errorf("%s: listed %s, not listed %s", setting, got[0].Config, got[1].Config)
		}
	}
}

func TestAgentSpawnListIsAskedForInThePrompt(t *testing.T) {
	e := newSyncEnv(t)
	omps := runAgentOmp(t, e, syncFakeOmp)
	job := startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{
		"name": "lead", "system_prompt": "lead", "tools": []any{"read", "task"}, "spawns": []any{"scout", "sonic"}, "omp_version": "0.0.0",
	}))
	view := syncOf(t, e.final(job))
	got := omps()
	if len(got) != 1 || got[0].Tools != "read,task" || strings.Contains(got[0].Config, "maxRecursionDepth") {
		t.Fatalf("omps: %+v", got)
	}
	if !strings.HasPrefix(got[0].Prompt, "lead\n\n") || !strings.Contains(got[0].Prompt, "scout, sonic") {
		t.Errorf("prompt: %q", got[0].Prompt)
	}
	if warnings := fmt.Sprint(view["warnings"]); !strings.Contains(warnings, "scout, sonic") {
		t.Errorf("warnings: %s", warnings)
	}
}

func TestAToolTheHostsOmpLacksEndsTheJobWithItsName(t *testing.T) {
	e := newSyncEnv(t)
	runAgentOmp(t, e, syncFakeOmp)
	job := startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "helper", "tools": []any{"read", "nosuch"}}))
	result := e.final(job)
	report, _ := result["report"].(string)
	if result["status"] != "error" || !strings.Contains(report, "Unknown tool in --tools: nosuch") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 {
		t.Errorf("launches: %d, want no retry", e.ops("launch"))
	}
}

func TestAgentPromptGoesWithTheCheckout(t *testing.T) {
	e := newSyncEnv(t)
	runAgentOmp(t, e, syncFakeOmp)
	job := startAgentJob(t, e, agentLaunch(e, "[write a.txt]", map[string]any{"name": "helper", "system_prompt": "go with it"}))
	e.final(job)
	e.awaitTasks()
	onHostPath := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".prompt")
	for _, path := range []string{agentPromptPath(job.ID), onHostPath} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("a job that can be continued: %v", err)
		}
	}
	job.mu.Lock()
	job.Sync.Landed = true
	job.mu.Unlock()
	globalStore.cleanCheckouts()
	for _, path := range []string{agentPromptPath(job.ID), onHostPath} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s stays without its checkout: %v", path, err)
		}
	}
}

func TestAgentNeedsALauncherThatStoresItsPrompt(t *testing.T) {
	e := newSyncEnv(t)
	runAgentOmp(t, e, syncFakeOmp)
	launcher, err := os.ReadFile(filepath.Join("client", "omp-rpc-host.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	// The same launcher, saying it has every feature but this one.
	without := regexp.MustCompile(`(features: \[[^\]]*)"agent",? *`)
	if !without.Match(launcher) {
		t.Fatal("the launcher's hello no longer lists the agent feature")
	}
	old := filepath.Join(t.TempDir(), "omp-rpc-host.mjs")
	if err := os.WriteFile(old, without.ReplaceAll(launcher, []byte("$1")), 0700); err != nil {
		t.Fatal(err)
	}
	onHost(t, e, `'[^']*/omp-rpc-host\.mjs'`, shellQuote(old))
	res, receipt := callTool(t, handleRun, agentLaunch(e, "hello", map[string]any{"name": "helper"}))
	if message, _ := receipt["__error_text"].(string); !res.IsError || !strings.Contains(message, "too old") {
		t.Fatalf("run: %v", receipt)
	}
	if e.ops("sync_receive") != 0 || e.refs("refs/omp-supervisor/") != "" {
		t.Error("something was copied for a launcher that cannot take the prompt")
	}
}

func TestCaptureLeavesTheSystemPromptOutOfAChunkedState(t *testing.T) {
	state, _ := json.Marshal(map[string]any{"type": "response", "command": "get_state", "success": true,
		"data": map[string]any{"sessionId": "kept", "systemPrompt": []string{"base", "AGENTMARK"}}})
	var chunks bytes.Buffer
	half := len(state) / 2
	for i, part := range [][]byte{state[:half], state[half:]} {
		line, _ := json.Marshal(struct {
			Type       string `json:"type"`
			ChunkID    string `json:"chunkId"`
			Index      int    `json:"index"`
			Count      int    `json:"count"`
			ByteLength int    `json:"byteLength"`
			Data       string `json:"data"`
		}{"rpc_chunk", "c1", i, 2, len(state), base64.StdEncoding.EncodeToString(part)})
		chunks.Write(append(line, '\n'))
	}
	for name, stream := range map[string][]byte{
		"whole":   append(slices.Clone(state), '\n'),
		"chunked": chunks.Bytes(),
		"cut off": state[:len(state)-3],
	} {
		var out bytes.Buffer
		w := newCaptureWriter(&out, 0)
		w.dropPrompt = true
		if _, err := w.Write(stream); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out.String(), "AGENTMARK") || name != "cut off" && !strings.Contains(out.String(), "kept") {
			t.Errorf("%s: captured %q", name, out.String())
		}
	}
}
