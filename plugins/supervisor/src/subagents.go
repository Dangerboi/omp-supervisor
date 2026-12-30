package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

const (
	maxSubagentRecords  = 200
	maxSubagentIDBytes  = 256
	maxSubagentText     = 300
	maxSubagentTask     = 1000
	subagentMessageCost = 40
	maxToolCallPreview  = 300

	rpcReassembledMax   = 64 * 1024 * 1024
	captureFrameMax     = 1024 * 1024
	rpcSubagentTooLarge = "exceeded the transport limit"
)

var rpcSubagentTimeout = 60 * time.Second

var subagentActions = []string{"list", "read", "steer", "cancel"}

// subagentRecord is what the Supervisor keeps of a subagent; omp forgets it as soon as it finishes.
type subagentRecord struct {
	ID          string     `json:"id"`
	Agent       string     `json:"agent,omitempty"`
	Description string     `json:"description,omitempty"`
	Task        string     `json:"task,omitempty"`
	Model       string     `json:"model,omitempty"`
	Status      string     `json:"status,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	UpdatedAt   *time.Time `json:"updated_at,omitempty"`
	EndedAt     *time.Time `json:"ended_at,omitempty"`
}

type subagentProgress struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	Description   string `json:"description"`
	ResolvedModel string `json:"resolvedModel"`
}

// subagentPayload covers omp's lifecycle and progress payloads and its get_subagents entries.
type subagentPayload struct {
	ID          string            `json:"id"`
	Agent       string            `json:"agent"`
	Description string            `json:"description"`
	Status      string            `json:"status"`
	Task        string            `json:"task"`
	LastUpdate  int64             `json:"lastUpdate"`
	Progress    *subagentProgress `json:"progress"`
}

func clipText(s string, max int) string {
	cut, _ := headCut(s, max)
	return cut
}

func (j *Job) subagentLocked(id string) *subagentRecord {
	for i := range j.Subagents {
		if j.Subagents[i].ID == id {
			return &j.Subagents[i]
		}
	}
	if len(j.Subagents) >= maxSubagentRecords {
		drop := max(0, slices.IndexFunc(j.Subagents, func(r subagentRecord) bool { return r.EndedAt != nil }))
		j.Subagents = slices.Delete(j.Subagents, drop, drop+1)
		j.SubagentsDropped++
	}
	j.Subagents = append(j.Subagents, subagentRecord{ID: id})
	return &j.Subagents[len(j.Subagents)-1]
}

func (j *Job) noteSubagentLocked(p subagentPayload, lifecycle bool, now time.Time) {
	id, status, description, model := p.ID, p.Status, p.Description, ""
	if p.Progress != nil {
		if id == "" {
			id, status = p.Progress.ID, p.Progress.Status
		}
		if description == "" {
			description = p.Progress.Description
		}
		model = p.Progress.ResolvedModel
	}
	if id == "" || len(id) > maxSubagentIDBytes {
		return
	}
	r := j.subagentLocked(id)
	for _, field := range []struct {
		dest  *string
		value string
		max   int
	}{{&r.Agent, p.Agent, maxSubagentText}, {&r.Description, description, maxSubagentText}, {&r.Task, p.Task, maxSubagentTask}, {&r.Model, model, maxSubagentText}} {
		if field.value != "" {
			*field.dest = clipText(field.value, field.max)
		}
	}
	if lifecycle {
		if status == "started" {
			status, r.EndedAt = "running", nil
			if r.StartedAt == nil {
				r.StartedAt = &now
			}
		} else {
			r.EndedAt = &now
		}
	} else if r.EndedAt != nil {
		return
	}
	r.Status, r.UpdatedAt = clipText(status, maxSubagentText), &now
}

// noteSubagentFrame keeps these frames away from activity, retry and report tracking: they describe the subagents, not the job.
func (c *rpcChild) noteSubagentFrame(frame rpcFrame) {
	var payload subagentPayload
	if json.Unmarshal(frame.Payload, &payload) != nil {
		return
	}
	lifecycle := frame.Type == "subagent_lifecycle"
	c.job.mu.Lock()
	c.job.noteSubagentLocked(payload, lifecycle, time.Now().UTC())
	c.job.mu.Unlock()
	if lifecycle && c.store != nil {
		c.store.save(c.job)
	}
}

func (c *rpcChild) subscribeSubagents() {
	_, err := c.command(map[string]any{"type": "set_subagent_subscription", "level": "progress"}, rpcAckTimeout, false)
	if err != nil {
		log.Printf("job %s: subagents are not recorded: %v", c.job.ID, err)
	}
	c.job.mu.Lock()
	c.job.SubagentsRecorded = err == nil
	// Those of an earlier omp of this job ended with it, without saying so.
	for i := range c.job.Subagents {
		if r := &c.job.Subagents[i]; r.EndedAt == nil {
			now := time.Now().UTC()
			r.EndedAt, r.Status = &now, ""
		}
	}
	c.job.mu.Unlock()
}

// chunkAssembler rebuilds the logical frames omp splits up under RPC protocol 2.
type chunkAssembler struct {
	id    string
	next  int
	count int
	buf   []byte
}

func isChunkLine(line []byte) bool {
	return bytes.HasPrefix(line, []byte(`{"type":"rpc_chunk"`))
}

// add returns the whole frame once its last chunk arrives.
func (a *chunkAssembler) add(line []byte) ([]byte, error) {
	var chunk struct {
		ChunkID    string `json:"chunkId"`
		Index      int    `json:"index"`
		Count      int    `json:"count"`
		ByteLength int    `json:"byteLength"`
		Data       string `json:"data"`
	}
	if err := json.Unmarshal(line, &chunk); err != nil {
		return nil, err
	}
	if chunk.Index == 0 {
		if chunk.ByteLength <= 0 || chunk.ByteLength > rpcReassembledMax {
			return nil, fmt.Errorf("RPC chunk sequence declares %d bytes", chunk.ByteLength)
		}
		*a = chunkAssembler{id: chunk.ChunkID, count: chunk.Count, buf: make([]byte, 0, chunk.ByteLength)}
	}
	if a.buf == nil || chunk.ChunkID != a.id || chunk.Index != a.next {
		*a = chunkAssembler{}
		return nil, fmt.Errorf("RPC chunk %d of %q is out of order", chunk.Index, chunk.ChunkID)
	}
	data, err := base64.StdEncoding.DecodeString(chunk.Data)
	if err != nil || len(a.buf)+len(data) > cap(a.buf) {
		*a = chunkAssembler{}
		return nil, fmt.Errorf("RPC chunk %d of %q is invalid", chunk.Index, chunk.ChunkID)
	}
	a.buf = append(a.buf, data...)
	a.next++
	if a.next < a.count {
		return nil, nil
	}
	whole := a.buf
	*a = chunkAssembler{}
	return whole, nil
}

// shrinkFrame cuts long strings until the frame fits a capture line, as omp does itself under protocol 1.
func shrinkFrame(line []byte) []byte {
	var frame any
	if json.Unmarshal(line, &frame) != nil {
		return nil
	}
	for max := 64 * 1024; max >= 256; max /= 4 {
		frame = shrinkStrings(frame, max)
		if out, err := json.Marshal(frame); err == nil && len(out) < captureFrameMax {
			return append(out, '\n')
		}
	}
	return nil
}

func shrinkStrings(value any, max int) any {
	switch v := value.(type) {
	case string:
		if cut, truncated := headCut(v, max); truncated {
			return cut + "…"
		}
	case []any:
		for i := range v {
			v[i] = shrinkStrings(v[i], max)
		}
	case map[string]any:
		for key := range v {
			v[key] = shrinkStrings(v[key], max)
		}
	}
	return value
}

type subagentTranscript struct {
	FromByte int64             `json:"fromByte"`
	NextByte int64             `json:"nextByte"`
	Reset    bool              `json:"reset"`
	Entries  []json.RawMessage `json:"entries"`
}

type subagentMessage struct {
	Role      string `json:"role"`
	Text      string `json:"text"`
	Truncated bool   `json:"truncated,omitempty"`
}

type subagentPage struct {
	Messages []subagentMessage
	After    int64
	Next     int64
	More     bool
	Reset    bool
}

func (c *rpcChild) subagentTranscript(id string, after int64) (*subagentTranscript, error) {
	command := func() (rpcFrame, error) {
		return c.command(map[string]any{"type": "get_subagent_messages", "subagentId": id, "fromByte": after}, rpcSubagentTimeout, false)
	}
	frame, err := command()
	if err != nil && strings.Contains(string(frame.Error), rpcSubagentTooLarge) {
		// Only protocol 2 can carry a transcript over 1 MiB, and it changes nothing for smaller frames.
		if _, nerr := c.command(map[string]any{"type": "negotiate_protocol", "protocolVersion": 2}, rpcAckTimeout, false); nerr != nil {
			return nil, fmt.Errorf("the transcript from byte %d on is over 1 MiB, more than this omp can send at once (%v)", after, nerr)
		}
		if frame, err = command(); err != nil && strings.Contains(string(frame.Error), rpcSubagentTooLarge) {
			return nil, fmt.Errorf("the transcript from byte %d on is over 64 MiB, more than omp can send at once", after)
		}
	}
	if err != nil {
		return nil, subagentRPCError("read", frame, err)
	}
	var t subagentTranscript
	if err := json.Unmarshal(frame.Data, &t); err != nil {
		return nil, fmt.Errorf("omp sent an unreadable subagent transcript: %v", err)
	}
	return &t, nil
}

func subagentEntryMessage(raw json.RawMessage) (subagentMessage, bool) {
	var entry struct {
		Type    string          `json:"type"`
		Content json.RawMessage `json:"content"`
		Message json.RawMessage `json:"message"`
	}
	if json.Unmarshal(raw, &entry) != nil {
		return subagentMessage{}, false
	}
	switch entry.Type {
	case "message":
		var message struct {
			Role         string          `json:"role"`
			Content      json.RawMessage `json:"content"`
			Command      string          `json:"command"`
			Output       string          `json:"output"`
			Summary      string          `json:"summary"`
			ErrorMessage string          `json:"errorMessage"`
		}
		if json.Unmarshal(entry.Message, &message) != nil {
			return subagentMessage{}, false
		}
		parts := []string{subagentContentText(message.Content), message.Summary, message.Command, message.Output}
		if message.ErrorMessage != "" {
			parts = append(parts, "[error: "+message.ErrorMessage+"]")
		}
		parts = slices.DeleteFunc(parts, func(s string) bool { return s == "" })
		return subagentMessage{Role: message.Role, Text: strings.Join(parts, "\n")}, true
	case "custom_message":
		return subagentMessage{Role: "custom", Text: subagentContentText(entry.Content)}, true
	}
	return subagentMessage{}, false
}

func subagentContentText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var blocks []struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return ""
	}
	var parts []string
	for _, block := range blocks {
		switch block.Type {
		case "text":
			parts = append(parts, block.Text)
		case "toolCall":
			parts = append(parts, strings.TrimSpace(fmt.Sprintf("[tool call: %s %s]", block.Name, clipText(string(block.Arguments), maxToolCallPreview))))
		case "image":
			parts = append(parts, "[image]")
		}
	}
	return strings.Join(parts, "\n")
}

func entryBytes(entries []json.RawMessage) int64 {
	var n int64
	for _, entry := range entries {
		n += int64(len(entry)) + 1
	}
	return n
}

// pageSubagentTranscript cuts a transcript at an entry boundary. fetch re-reads it from another byte.
func pageSubagentTranscript(t *subagentTranscript, maxChars int, fetch func(int64) (*subagentTranscript, error)) (subagentPage, error) {
	page := subagentPage{Messages: []subagentMessage{}, After: t.FromByte, Next: t.NextByte, Reset: t.Reset}
	used := 0
	for i, entry := range t.Entries {
		message, ok := subagentEntryMessage(entry)
		if !ok {
			continue
		}
		if len(page.Messages) > 0 && used+len(message.Text)+subagentMessageCost > maxChars {
			next, err := entryBoundary(t, i, fetch)
			if err != nil {
				return subagentPage{}, err
			}
			page.Next, page.More = next, true
			return page, nil
		}
		message.Text, message.Truncated = headCut(message.Text, maxChars)
		used += len(message.Text) + subagentMessageCost
		page.Messages = append(page.Messages, message)
	}
	return page, nil
}

// entryBoundary finds the byte a read must start at for entry i to come first. omp sends parsed entries
// without offsets, so their lengths only add up when no line was malformed or escaped differently.
func entryBoundary(t *subagentTranscript, i int, fetch func(int64) (*subagentTranscript, error)) (int64, error) {
	head, tail := entryBytes(t.Entries[:i]), entryBytes(t.Entries[i:])
	if t.FromByte+head+tail == t.NextByte {
		return t.FromByte + head, nil
	}
	want := len(t.Entries) - i
	for _, at := range []int64{t.NextByte - tail, t.FromByte + head} {
		if at <= t.FromByte || at >= t.NextByte {
			continue
		}
		again, err := fetch(at)
		if err != nil {
			return 0, err
		}
		if len(again.Entries) >= want && bytes.Equal(again.Entries[0], t.Entries[i]) {
			return at, nil
		}
	}
	var failed error
	past := sort.Search(int(t.NextByte-t.FromByte), func(n int) bool {
		if failed != nil {
			return true
		}
		again, err := fetch(t.FromByte + int64(n))
		if err != nil {
			failed = err
			return true
		}
		return len(again.Entries) < want
	})
	if failed != nil {
		return 0, failed
	}
	at := t.FromByte + int64(past) - 1
	again, err := fetch(at)
	if err != nil {
		return 0, err
	}
	if at <= t.FromByte || len(again.Entries) == 0 || !bytes.Equal(again.Entries[0], t.Entries[i]) {
		return 0, errors.New("could not find where the next message starts in this transcript; read it with a larger max_chars")
	}
	return at, nil
}

// subagentIDMiddleware keeps a call meant for one subagent from acting on its whole job.
func subagentIDMiddleware(next server.ToolHandlerFunc) server.ToolHandlerFunc {
	return func(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if tool := request.Params.Name; tool != "subagents" {
			args := request.GetArguments()
			if firstNonEmptyArg(args, "subagent_id", "subagentId") != "" {
				return mcp.NewToolResultError(fmt.Sprintf("%s does not take a subagent_id and would act on the whole job; use subagents with action read, steer or cancel. Nothing was done.", tool)), nil
			}
		}
		return next(ctx, request)
	}
}

func subagentRPCError(action string, frame rpcFrame, err error) error {
	reason := string(frame.Error)
	if reason == "" {
		return fmt.Errorf("subagents %s failed: %v", action, err)
	}
	if strings.HasPrefix(strings.ToLower(reason), "unknown command") {
		return fmt.Errorf("this job's omp does not support subagents over RPC: %s", reason)
	}
	if strings.HasPrefix(reason, "Subagent not running") {
		return fmt.Errorf("%s. It has finished or is between two turns; check it with action list and, if it is still running, try again", reason)
	}
	return fmt.Errorf("subagents %s refused: %s", action, reason)
}

func handleSubagents(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := request.GetArguments()
	fail := func(format string, a ...any) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultError(fmt.Sprintf(format, a...)), nil
	}
	action := strings.ToLower(getStringArg(args, "action", "list"))
	if !containsString(subagentActions, action) {
		return fail("unknown action %q (use list, read, steer or cancel)", action)
	}
	jobID := getJobID(args)
	if jobID == "" {
		return fail("job_id is required")
	}
	id := getStringArg(args, "subagent_id", "")
	if action != "list" && id == "" {
		return fail("subagent_id is required for %s; action list shows the ids", action)
	}
	text := firstNonEmptyArg(args, "text", "message", "prompt")
	if action == "steer" && strings.TrimSpace(text) == "" {
		return fail("text is required for steer")
	}
	var after int64
	if raw, ok := args["after"]; ok && raw != nil {
		n, ok := raw.(float64)
		if !ok || n < 0 || n != math.Trunc(n) || n > 1<<53 {
			return fail("after must be a non-negative whole number: 0, or next from the previous page")
		}
		after = int64(n)
	}
	source, err := promptSourceArg(args)
	if err != nil {
		return fail("%v", err)
	}
	job := globalStore.get(jobID)
	if job == nil {
		return fail("job %q not found", jobID)
	}
	if !callerLinkedJob(args, job) {
		return fail("caller session is not a parent of this job")
	}

	job.mu.RLock()
	backend, steerable, child := job.Backend, job.Steerable, job.rpc
	live := job.Status == "running" && child != nil && job.aliveLocked()
	job.mu.RUnlock()
	live = live && !child.isClosed()
	if backend != "" {
		return fail("job %s runs on the %s backend; only omp jobs have subagents to show", jobID, backend)
	}
	if !steerable {
		return fail("job %s runs in print mode (omp -p), which does not report its subagents; start it with steerable: true", jobID)
	}

	out := map[string]any{"job_id": jobID}
	if action == "list" {
		if live {
			if err := child.refreshSubagents(); err != nil {
				return fail("%v", err)
			}
		}
		job.mu.RLock()
		defer job.mu.RUnlock()
		if !live && !job.SubagentsRecorded {
			return fail("job %s is no longer running and the Supervisor has no record of its subagents: it ran before v0.13.0 or on an omp that does not report them", jobID)
		}
		out["live"], out["subagents"] = live, append([]subagentRecord{}, job.Subagents...)
		if job.SubagentsDropped > 0 {
			out["dropped"] = job.SubagentsDropped
		}
		return jsonToolResult(ctx, out)
	}

	if !live {
		return fail("job %s is no longer running, so its subagents cannot be reached with %s; action list still shows them", jobID, action)
	}
	out["subagent_id"] = id
	switch action {
	case "read":
		fetch := func(at int64) (*subagentTranscript, error) { return child.subagentTranscript(id, at) }
		transcript, err := fetch(after)
		if err != nil {
			return fail("%v", err)
		}
		page, err := pageSubagentTranscript(transcript, clampMaxChars(getIntArg(args, "max_chars", defaultMaxChars)), fetch)
		if err != nil {
			return fail("%v", err)
		}
		out["messages"], out["after"], out["next"], out["more"], out["reset"] = page.Messages, page.After, page.Next, page.More, page.Reset
	case "steer":
		if from := getStringArg(args, "from", ""); source != nil {
			text = source.From + ": " + text
		} else if from != "" {
			text = from + ": " + text
		}
		if frame, err := child.command(map[string]any{"type": "steer_subagent", "subagentId": id, "message": text}, rpcSubagentTimeout, false); err != nil {
			return fail("%v", subagentRPCError(action, frame, err))
		}
		out["delivered"] = true
	case "cancel":
		frame, err := child.command(map[string]any{"type": "cancel_subagent", "subagentId": id}, rpcSubagentTimeout, false)
		if err != nil {
			return fail("%v", subagentRPCError(action, frame, err))
		}
		var data struct {
			Cancelled bool `json:"cancelled"`
		}
		if err := json.Unmarshal(frame.Data, &data); err != nil {
			return fail("omp gave no answer on whether %s was cancelled", id)
		}
		out["cancelled"] = data.Cancelled
		if !data.Cancelled {
			out["note"] = "Nothing was stopped: the subagent has finished, is unknown, or is between two turns. Check it with action list and, if it is still running, try again."
		}
	}
	return jsonToolResult(ctx, out)
}

// refreshSubagents merges omp's live list into the job's record.
func (c *rpcChild) refreshSubagents() error {
	frame, err := c.command(map[string]any{"type": "get_subagents"}, rpcSubagentTimeout, false)
	if err != nil {
		return subagentRPCError("list", frame, err)
	}
	var data struct {
		Subagents []subagentPayload `json:"subagents"`
	}
	if err := json.Unmarshal(frame.Data, &data); err != nil {
		return fmt.Errorf("omp sent an unreadable subagent list: %v", err)
	}
	running := make(map[string]bool, len(data.Subagents))
	c.job.mu.Lock()
	defer c.job.mu.Unlock()
	for _, p := range data.Subagents {
		running[p.ID] = true
		at := time.Now().UTC()
		if p.LastUpdate > 0 {
			at = time.UnixMilli(p.LastUpdate).UTC()
		}
		c.job.noteSubagentLocked(p, false, at)
	}
	for i := range c.job.Subagents {
		// Left over from a process that ended before omp could report the end.
		if r := &c.job.Subagents[i]; r.EndedAt == nil && !running[r.ID] {
			r.Status = ""
		}
	}
	return nil
}
