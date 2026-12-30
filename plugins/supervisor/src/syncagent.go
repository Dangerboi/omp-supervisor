package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// The launcher holds the same limit.
	agentPromptLimit = 256 << 10
	agentNameLimit   = 200
	agentThinkingOff = "inherit"
)

// agentSpec is sync.agent of a launch: the definition the caller's task tool would run.
type agentSpec struct {
	Name, Prompt, Model, Thinking, Source, OmpVersion string
	// Tools is nil when the definition names none, which leaves the call and the policy to decide.
	Tools []string
	// Spawns lists the agents the job may start; "*" alone means any, and none at all means no task tool.
	Spawns []string
}

// jobAgent is what a job keeps of its agent. The prompt itself is in a file of its own, and the tools,
// model and thinking are the job's.
type jobAgent struct {
	Name       string `json:"name"`
	PromptHash string `json:"prompt_sha256,omitempty"`
	NoSpawn    bool   `json:"no_spawn,omitempty"`
}

func parseAgentSpec(raw any) (*agentSpec, error) {
	options, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("sync.agent must be an object with name and system_prompt")
	}
	spec := &agentSpec{}
	fields := map[string]*string{
		"name": &spec.Name, "system_prompt": &spec.Prompt, "model": &spec.Model,
		"thinking": &spec.Thinking, "source": &spec.Source, "omp_version": &spec.OmpVersion,
	}
	for key, value := range options {
		var err error
		switch {
		case value == nil:
		case key == "tools":
			if spec.Tools, err = agentNames(value); err == nil {
				err = validateLaunchLimits(spec.Tools, "")
			}
		case key == "spawns":
			if value == "*" {
				spec.Spawns = []string{"*"}
			} else {
				spec.Spawns, err = agentNames(value)
			}
		case fields[key] != nil:
			if *fields[key], ok = value.(string); !ok {
				err = errors.New("it must be a string")
			}
		default:
			return nil, fmt.Errorf("sync.agent has no field %q", key)
		}
		if err != nil {
			return nil, fmt.Errorf("sync.agent.%s: %w", key, err)
		}
	}
	if spec.Name == "" || len(spec.Name) > agentNameLimit {
		return nil, fmt.Errorf("sync.agent.name must have 1 to %d bytes", agentNameLimit)
	}
	if len(spec.Prompt) > agentPromptLimit {
		return nil, fmt.Errorf("sync.agent.system_prompt is %d bytes, over the limit of %d", len(spec.Prompt), agentPromptLimit)
	}
	if spec.Thinking != "" && spec.Thinking != agentThinkingOff && !knownThinkingLevels[spec.Thinking] {
		return nil, fmt.Errorf("sync.agent.thinking %q is not a thinking level", spec.Thinking)
	}
	return spec, nil
}

func agentNames(value any) ([]string, error) {
	list, ok := value.([]any)
	if !ok {
		return nil, errors.New("it must be a list of names")
	}
	names := make([]string, 0, len(list))
	for _, entry := range list {
		name, ok := entry.(string)
		if !ok || name == "" || len(name) > agentNameLimit {
			return nil, errors.New("it must be a list of names")
		}
		names = append(names, name)
	}
	return names, nil
}

// applyAgent gives a launch the agent's model and thinking where the call names none.
func (spec *jobSpec) applyAgent() {
	if spec.Sync == nil || spec.Sync.agent == nil {
		return
	}
	agent := spec.Sync.agent
	called := strings.TrimSpace(spec.RawModel)
	if _, _, suffixed := parseModelAndThinking(called, ""); spec.Thinking == "" && !suffixed && agent.Thinking != agentThinkingOff {
		spec.Thinking = agent.Thinking
	}
	if called == "" {
		spec.RawModel = agent.Model
	}
}

// promptText is what the host appends to omp's system prompt.
func (a *agentSpec) promptText() string {
	if len(a.Spawns) == 0 || a.Spawns[0] == "*" {
		return a.Prompt
	}
	return a.Prompt + "\n\nOf all agents, start only these with task: " + strings.Join(a.Spawns, ", ") + "."
}

// agentTools narrows what the call and the policy granted by the agent's list and its spawns. A nil
// result leaves every tool; an empty grant is an error, since omp reads no list as every tool.
func agentTools(name string, granted, listed []string, noSpawn bool) ([]string, error) {
	tools := granted
	if listed != nil {
		tools = []string{}
		for _, tool := range listed {
			if (len(granted) == 0 || slices.Contains(granted, tool)) && !slices.Contains(tools, tool) {
				tools = append(tools, tool)
			}
		}
	}
	if noSpawn && slices.Contains(tools, "task") {
		tools = slices.DeleteFunc(slices.Clone(tools), func(tool string) bool { return tool == "task" })
	}
	if tools != nil && len(tools) == 0 {
		return nil, fmt.Errorf("agent %s would get no tool: its list, the call's tools and the tool cap have none in common (the agent has: %s)", name, firstNonEmpty(strings.Join(listed, ", "), "every tool"))
	}
	return tools, nil
}

// agentOverlay sets for this job what --tools cannot say, and leaves overlay unchanged. No spawns keeps
// every tool from starting subagents. With a tool list, omp adds none of its own, and the two searches
// that are off or automatic by default are on when listed: omp exits on a listed tool it does not offer.
func agentOverlay(overlay map[string]any, noSpawn bool, tools []string) map[string]any {
	if !noSpawn && len(tools) == 0 {
		return overlay
	}
	out := map[string]any{}
	for key, value := range overlay {
		out[key] = value
	}
	if noSpawn {
		out["task"] = map[string]any{"maxRecursionDepth": 0}
	}
	if len(tools) > 0 {
		out["goal"] = map[string]any{"enabled": false}
		out["dev"] = map[string]any{"autoqa": false}
		if slices.Contains(tools, "ast_grep") {
			out["astGrep"] = map[string]any{"enabled": true}
		}
		if slices.Contains(tools, "find") {
			out["find"] = map[string]any{"enabled": "on"}
		}
	}
	return out
}

func agentPromptPath(checkoutID string) string {
	return filepath.Join(syncDataDir(), "agent-prompts", checkoutID+".md")
}

// saveAgent writes the prompt where every later launch of the checkout reads it.
func saveAgent(spec *agentSpec, checkoutID string) (*jobAgent, error) {
	agent := &jobAgent{Name: spec.Name, NoSpawn: len(spec.Spawns) == 0}
	text := spec.promptText()
	if text == "" {
		return agent, nil
	}
	if len(text) > agentPromptLimit {
		return nil, fmt.Errorf("the system prompt of agent %s with its list of spawns is over the limit of %d bytes", spec.Name, agentPromptLimit)
	}
	path := agentPromptPath(checkoutID)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, fmt.Errorf("cannot keep the agent's prompt: %w", err)
	}
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		return nil, fmt.Errorf("cannot keep the agent's prompt: %w", err)
	}
	sum := sha256.Sum256([]byte(text))
	agent.PromptHash = hex.EncodeToString(sum[:])
	return agent, nil
}

// dropAgentPrompt removes the prompt of a checkout no job can be continued in.
func dropAgentPrompt(checkoutID string) {
	if err := os.Remove(agentPromptPath(checkoutID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("job %s: the agent's prompt could not be removed: %v", checkoutID, err)
	}
}

func agentWarnings(spec *agentSpec, machine, hostOmp string) []string {
	var warnings []string
	if len(spec.Spawns) > 0 && spec.Spawns[0] != "*" {
		warnings = append(warnings, fmt.Sprintf("omp has no flag for which subagents a job may start, so agent %s is only asked in its prompt to start no other than %s.", spec.Name, strings.Join(spec.Spawns, ", ")))
	}
	here, there := strings.TrimPrefix(spec.OmpVersion, "omp/"), strings.TrimPrefix(hostOmp, "omp/")
	if here != "" && there != "" && here != there {
		warnings = append(warnings, fmt.Sprintf("omp on %s is %s and on this machine %s, so agent %s may behave differently there.", machine, there, here, spec.Name))
	}
	return warnings
}

// agentKept is the agent of the job this omp continues or belongs to, and the checkout it is filed under.
func (spec jobSpec) agentKept() (*jobAgent, string) {
	if spec.attach != nil {
		job := spec.attach.job
		job.mu.RLock()
		defer job.mu.RUnlock()
		if job.Sync == nil {
			return nil, ""
		}
		return job.Sync.Agent, job.Sync.CheckoutID
	}
	if spec.Sync == nil || spec.Sync.prior == nil {
		return nil, ""
	}
	return spec.Sync.prior.Agent, spec.Sync.prior.CheckoutID
}

// sendAgentPrompt stores the prompt on the host before an omp starts there: it is too large for the
// launch line, and every start gets the text the job was launched with.
func sendAgentPrompt(ctx context.Context, target *remoteMachine, agent *jobAgent, checkoutID string) error {
	text, err := os.ReadFile(agentPromptPath(checkoutID))
	if err != nil {
		return fmt.Errorf("the prompt of agent %s is gone from this machine: %w", agent.Name, err)
	}
	if sum := sha256.Sum256(text); hex.EncodeToString(sum[:]) != agent.PromptHash {
		return fmt.Errorf("the saved prompt of agent %s changed on this machine", agent.Name)
	}
	hub, err := hubID()
	if err != nil {
		return fmt.Errorf("cannot read this hub's id: %w", err)
	}
	const op = "agent_prompt"
	request := map[string]any{"op": op, "job_id": checkoutID, "hub_id": hub, "bytes": len(text)}
	ctx, cancel := context.WithTimeout(ctx, remoteConnectLimit(target))
	defer cancel()
	var reply struct {
		Stored bool `json:"stored"`
	}
	send := func(w io.Writer) error {
		_, err := w.Write(text)
		return err
	}
	err = hostCall(ctx, target, op, request, send, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Stored })
	})
	if err != nil {
		return fmt.Errorf("the agent's prompt did not reach the host: %w", err)
	}
	return nil
}
