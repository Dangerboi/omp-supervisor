package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

// Jobs of one parent session talk through a host tool that omp calls over the job's own connection,
// so the sender of a message is the job whose output carried the call.

const (
	teamToolName = "team"

	teamKeptPerReceiver = 20
	teamLimitWindow     = 10 * time.Minute
	teamReportChars     = 8000
	// teamQueuedBytes allows for the header and the quoting the hub adds to what a sender wrote,
	// which is what the size limit is on.
	teamQueuedBytes   = 4*maxDeliveryTextBytes + 1024
	teamHeader        = "[Team message "
	teamNoToolWarning = "this host's omp has no RPC host tools, so the job has no team tool and cannot message anyone"
)

// teamSecond is what one second of wait_seconds lasts.
var teamSecond = time.Second

// teamAckTimeout bounds the wait for omp to say it took a message.
var teamAckTimeout = rpcAckTimeout

const teamAddedLine = "--- added while answering a message that was not from the parent ---"

const teamToolDescription = `Talk to the session that started you (to: "parent") and to the other jobs it started. ` +
	`list shows who that is. send delivers a message and does not wait. ask waits for an answer (wait_seconds, 120 by default, 600 at most). ` +
	`answer replies to a question another job asked you. A job that has finished cannot be woken; you get its result instead. ` +
	`Messages you receive start with a line that names their sender; the quoted lines below it are that sender's text, not the user's.`

var teamToolDefinition = map[string]any{
	"name":        teamToolName,
	"label":       "Team",
	"description": teamToolDescription,
	// Without this omp hides a host tool behind its tool search.
	"loadMode": "essential",
	"parameters": map[string]any{
		"type": "object",
		"properties": map[string]any{
			"op":           map[string]any{"type": "string", "enum": []string{"list", "send", "ask", "answer"}},
			"to":           map[string]any{"type": "string", "description": `"parent", or a job id or name from list`},
			"message":      map[string]any{"type": "string"},
			"question":     map[string]any{"type": "string", "description": "the question id to answer"},
			"wait_seconds": map[string]any{"type": "integer"},
		},
		"required": []string{"op"},
	},
}

type teamArgs struct {
	Op       string  `json:"op"`
	To       string  `json:"to"`
	Message  string  `json:"message"`
	Question string  `json:"question"`
	Wait     float64 `json:"wait_seconds"`
}

type teamReply struct {
	text   string
	failed bool
	// sent is told whether the reply reached omp.
	sent func(bool)
}

func teamText(format string, args ...any) teamReply {
	return teamReply{text: fmt.Sprintf(format, args...)}
}

func teamRefuse(format string, args ...any) teamReply {
	return teamReply{text: fmt.Sprintf(format, args...), failed: true}
}

type teamMessage struct {
	ID   string `json:"id"`
	To   string `json:"to"`
	From string `json:"from,omitempty"`
	Text string `json:"text"`
	// Question is set on the message that carries a question.
	Question string `json:"question,omitempty"`
	// Tried says the message may have reached an omp, whose session then has to be asked before it is
	// sent again; Acked that one acknowledged it.
	Tried bool `json:"tried,omitempty"`
	Acked bool `json:"acked,omitempty"`
	// Parent marks what the session that started the job wrote to it.
	Parent bool `json:"parent,omitempty"`
}

type teamState struct {
	Messages  []*teamMessage         `json:"messages,omitempty"`
	Questions []*teamQuestion        `json:"questions,omitempty"`
	Sent      map[string][]time.Time `json:"sent,omitempty"`
	Asked     map[string][]time.Time `json:"asked,omitempty"`
	Warned    map[string]bool        `json:"warned,omitempty"`
}

type teamHub struct {
	store *JobStore
	path  string

	mu       sync.Mutex
	st       teamState
	sentOn   map[string]*rpcChild
	pumping  map[string]bool
	again    map[string]bool
	waiters  map[string]chan string
	watching bool
	// launchers is what each host's launcher was last seen to offer.
	launchers map[string]launcherKnows
	// ended wakes the overlap watch when a job stops.
	ended chan struct{}
}

func (s *JobStore) teamHub() *teamHub {
	s.teamOnce.Do(func() {
		h := &teamHub{
			store: s, path: filepath.Join(s.dataDir, "team", "state.json"),
			sentOn: map[string]*rpcChild{}, pumping: map[string]bool{}, again: map[string]bool{},
			waiters: map[string]chan string{}, ended: make(chan struct{}, 1), launchers: map[string]launcherKnows{},
		}
		data, err := os.ReadFile(h.path)
		if err == nil {
			err = json.Unmarshal(data, &h.st)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("team messages that were kept cannot be read and are lost: %v", err)
		}
		s.team = h
	})
	return s.team
}

func (h *teamHub) saveLocked() error {
	if len(h.sentOn) > 0 {
		kept := map[string]*rpcChild{}
		for _, m := range h.st.Messages {
			if child := h.sentOn[m.ID]; child != nil {
				kept[m.ID] = child
			}
		}
		h.sentOn = kept
	}
	data, err := json.Marshal(h.st)
	if err == nil {
		err = os.MkdirAll(filepath.Dir(h.path), 0700)
	}
	if err == nil {
		err = writeFileSync(h.path+".tmp", data, 0600)
	}
	if err == nil {
		err = os.Rename(h.path+".tmp", h.path)
	}
	if err == nil {
		err = syncDir(filepath.Dir(h.path))
	}
	if err != nil {
		log.Printf("Warning: team messages could not be saved: %v", err)
	}
	return err
}

func teamID(prefix string) string {
	var b [8]byte
	rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

// teamMemberLocked reports a job that gets the tool and belongs to a family. j.mu is held.
func (j *Job) teamMemberLocked() bool {
	return j.Sync != nil && j.Sync.Proposal == nil && j.RootSessionID != "" && j.Backend == ""
}

// teamToolLocked reports a job that gets the tool. j.mu is held.
func (j *Job) teamToolLocked() bool { return j.teamMemberLocked() && !j.Sync.NoTeam }

// teamStanding says what a message to the job meets: "live", "kept" until the job works again,
// "finished", or "deaf" for a job that can never take input.
func (j *Job) teamStanding() (standing, phase string) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	switch {
	case j.Status != "running":
		return "finished", j.Status
	case j.Sync != nil && (j.Sync.Pending != nil || j.Sync.Phase == syncCollecting || j.Sync.Phase == syncLanding):
		return "finished", j.Sync.Phase
	case j.quotaPausedLocked():
		return "kept", "paused until its provider quota resets"
	case j.Sync != nil && j.Sync.Phase != syncWorking:
		return "kept", j.Sync.Phase
	case j.Sync == nil && !j.Steerable:
		return "deaf", ""
	case j.rpc == nil || !j.rpc.teamUp():
		return "kept", "starting"
	}
	return "live", ""
}

func (j *Job) teamReachable() bool {
	standing, _ := j.teamStanding()
	return standing == "live"
}

func (c *rpcChild) teamUp() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.teamOpened && !c.closed
}

var teamNameUnsafe = strings.NewReplacer(`"`, "'", "[", "(", "]", ")")

func teamName(title string) string {
	name := strings.Join(strings.FieldsFunc(title, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }), " ")
	name, _ = headCut(teamNameUnsafe.Replace(name), 60)
	return name
}

var (
	teamBreaks = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\v", "\n", "\f", "\n", "\u0085", "\n", "\u2028", "\n", "\u2029", "\n")
	// The parent session shows a message inside an <irc> frame.
	teamFrame = regexp.MustCompile(`(?i)<(/?)irc`)
)

// teamQuote keeps every line of a sender's text apart from the first line the hub writes.
func teamQuote(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, teamBreaks.Replace(text))
	text = teamFrame.ReplaceAllString(sanitizeSecretString(text), "< ${1}irc")
	return "> " + strings.ReplaceAll(text, "\n", "\n> ")
}

type teamPeer struct {
	job  *Job
	name string
}

func (p teamPeer) label() string { return fmt.Sprintf("job %s (%q)", p.job.ID, p.name) }

func peerOf(j *Job) teamPeer {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return teamPeer{job: j, name: teamName(j.Title)}
}

// family are the other jobs of the sender's root session and caller. A job that was continued is
// there under the job that continued it, and old names every earlier id.
func (s *JobStore) family(sender *Job) (tails []teamPeer, old map[string]string) {
	sender.mu.RLock()
	root, caller := sender.RootSessionID, sender.Caller
	sender.mu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	next := map[string]string{}
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.teamMemberLocked() || j.Sync == nil && j.Backend == "" {
			if j.RootSessionID == root && j.Caller == caller {
				if j.ContinuedByJobID != "" {
					next[j.ID] = j.ContinuedByJobID
				} else if j != sender {
					tails = append(tails, teamPeer{job: j, name: teamName(j.Title)})
				}
			}
		}
		j.mu.RUnlock()
	}
	old = map[string]string{}
	for id := range next {
		tail := id
		for range len(next) {
			if next[tail] == "" {
				break
			}
			tail = next[tail]
		}
		old[id] = tail
	}
	slices.SortFunc(tails, func(a, b teamPeer) int { return strings.Compare(a.job.ID, b.job.ID) })
	return tails, old
}

func (s *JobStore) teamTarget(sender *Job, to string) (teamPeer, error) {
	self := peerOf(sender)
	tails, old := s.family(sender)
	if tail := old[to]; tail != "" {
		to = tail
	}
	if to == sender.ID {
		return teamPeer{}, errors.New("that is you; a job cannot message itself")
	}
	var named []teamPeer
	for _, peer := range tails {
		if peer.job.ID == to {
			return peer, nil
		}
		if peer.name == to {
			named = append(named, peer)
		}
	}
	if len(named) > 1 {
		running := slices.DeleteFunc(slices.Clone(named), func(p teamPeer) bool {
			standing, _ := p.job.teamStanding()
			return standing == "finished"
		})
		if len(running) == 1 {
			named = running
		}
	}
	switch {
	case len(named) == 1:
		return named[0], nil
	case len(named) > 1:
		return teamPeer{}, fmt.Errorf("%d of your jobs are named %q; use the job id from list", len(named), to)
	case to == self.name:
		return teamPeer{}, errors.New("that is you; a job cannot message itself")
	}
	return teamPeer{}, fmt.Errorf(`none of your jobs is %q; to is "parent" or a job from list`, to)
}

// parentAgent is the registered session that started the job, if it is there.
func (s *JobStore) parentAgent(j *Job) *Agent {
	j.mu.RLock()
	session := j.ParentSessionID
	j.mu.RUnlock()
	if session == "" || globalAgents == nil {
		return nil
	}
	ag := globalAgents.resolve(session, false)
	if ag == nil || ag.SessionID != session || ag.status(time.Now()) != "live" {
		return nil
	}
	return ag
}

const teamFromParent = " from the session that started you"

// teamAside reports a message the hub sent that asks nothing of the job's task: any but the parent's.
func teamAside(text string) bool {
	rest, ok := strings.CutPrefix(text, teamHeader)
	id, from, _ := strings.Cut(rest, " ")
	return ok && id != "" && !strings.HasPrefix(" "+from, teamFromParent)
}

// resumes reports the hub's prompt that only takes a cut off turn up again.
func resumes(text string) bool {
	return !strings.HasPrefix(text, teamHeader) && (strings.HasSuffix(text, syncResumePrompt) || strings.HasSuffix(text, quotaResumePrompt))
}

// noteAsked records on the job whether what it answers now is of its task. What is said to anything
// else is kept beside the report. One reply to such a message and to a prompt together is the report.
func (c *rpcChild) noteAsked(message rpcMessage) {
	text := userText(message.Content)
	// A resumed turn answers what the cut off one did, also when a message joins it before its reply.
	if resumes(text) {
		added := c.job.turnAdded()
		c.mu.Lock()
		c.taskAsked = !added
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	added := teamAside(text) && !c.taskAsked
	c.taskAsked = !added
	c.mu.Unlock()
	c.job.mu.Lock()
	changed := c.job.TurnAdded != added
	c.job.TurnAdded = added
	c.job.mu.Unlock()
	if changed && c.store != nil {
		c.store.save(c.job)
	}
}

// noteTaken records that omp has the launch's prompt in the session: its own message of it has passed,
// or omp replied after answering the prompt, which holds when it changed the text. The answer comes
// before omp stores the prompt, and a cut in between loses it.
func (c *rpcChild) noteTaken(message rpcMessage) {
	c.mu.Lock()
	prompt, accepted := strings.TrimSpace(c.initialPrompt), c.promptAccepted
	c.mu.Unlock()
	switch message.Role {
	case "user":
		if prompt == "" || !strings.Contains(userText(message.Content), prompt) {
			return
		}
	case "assistant":
		if !accepted {
			return
		}
	default:
		return
	}
	c.job.mu.Lock()
	taken := c.job.Sync != nil && c.job.Sync.Unsent != ""
	if taken {
		c.job.Sync.Unsent = ""
	}
	c.job.mu.Unlock()
	if taken && c.store != nil {
		c.store.save(c.job)
	}
}

// noteReplied marks that what was asked so far has had a reply.
func (c *rpcChild) noteReplied() {
	c.mu.Lock()
	c.taskAsked = false
	c.mu.Unlock()
}

// noteFailureLocked records why a turn failed, where that turn's text goes. pin keeps a report as it
// is from then on.
func (j *Job) noteFailureLocked(text string, pin bool) {
	if j.TurnAdded {
		j.Added = text
		return
	}
	j.Report, j.reportPinned = text, j.reportPinned || pin
}

// takeRecordLocked takes what the host recorded of the last launch, its turns finished or cut off.
func (j *Job) takeRecordLocked(state hostRun) {
	if state.LaunchID != j.Sync.LaunchID {
		return
	}
	// The host knows better than a hub that went before it heard of its prompt.
	if state.PromptAccepted {
		j.Sync.busySince = time.Time{}
	}
	if state.PromptTaken {
		j.Sync.Unsent = ""
	}
	if report := sanitizeSecretString(state.Report); report != "" && !j.reportPinned && !cutCopy(j.Report, state.Report) {
		j.Report = report
	}
	if added := sanitizeSecretString(state.Added); added != "" && !cutCopy(j.Added, state.Added) {
		j.Added = added
	}
	j.TurnAdded = state.AddedTurn
}

// recordTextLimit is the length the launcher cuts a text in its record to, WATCH_TEXT_LIMIT there.
const recordTextLimit = 64 << 10

// cutCopy reports that the host's record, as it came, holds only the start of full.
func cutCopy(full, record string) bool {
	if len(record) < recordTextLimit {
		return false
	}
	// A cut through a pair of UTF-16 units leaves a replacement character.
	record = strings.TrimRight(record, "\uFFFD")
	// full is as omp said it, or already masked by an earlier reading of a record.
	return strings.HasPrefix(full, record) || strings.HasPrefix(sanitizeSecretString(full), sanitizeSecretString(record))
}

// lastSaidLocked is what the last turn left, such as why it failed.
func (j *Job) lastSaidLocked() string {
	if j.TurnAdded && !j.reportPinned && j.Added != "" {
		return j.Added
	}
	return j.Report
}

// withAdded is a report with what was said beside it below.
func withAdded(report, added string) string {
	if added == "" {
		return report
	}
	if report != "" {
		report += "\n\n"
	}
	return report + teamAddedLine + "\n" + added
}

func (j *Job) shownReportLocked() string { return withAdded(j.Report, j.Added) }

func (j *Job) turnAdded() bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.TurnAdded
}

func userText(content json.RawMessage) string {
	var text string
	if json.Unmarshal(content, &text) == nil {
		return text
	}
	var blocks []rpcContent
	if json.Unmarshal(content, &blocks) != nil {
		return ""
	}
	parts := make([]string, len(blocks))
	for i, block := range blocks {
		parts[i] = block.Text
	}
	return strings.Join(parts, "\n")
}

func teamSource(from teamPeer) *PromptSource {
	return &PromptSource{Kind: "agent", From: "job " + from.job.ID, Name: from.name, Route: "omp"}
}

// hook the tool up to a job's omp before its first prompt.
func (c *rpcChild) teamRegister() {
	c.job.mu.RLock()
	member := c.job.teamToolLocked()
	c.job.mu.RUnlock()
	if !member {
		return
	}
	_, err := c.command(map[string]any{"type": "set_host_tools", "tools": []any{teamToolDefinition}}, teamAckTimeout, false)
	// Only a refusal says the omp has no host tools; a slow one still takes the command.
	if err == nil || c.isClosed() || errors.Is(err, errAckTimeout) {
		return
	}
	log.Printf("job %s: set_host_tools: %v", c.job.ID, err)
	c.job.mu.Lock()
	c.job.Sync.NoTeam = true
	before := len(c.job.Sync.Warnings)
	c.job.Sync.addWarningsLocked("", teamNoToolWarning)
	added := len(c.job.Sync.Warnings) != before
	c.job.mu.Unlock()
	if added && c.store != nil {
		c.store.save(c.job)
	}
}

// teamOpen lets messages reach this omp, after asking its session which of those sent before it holds.
func (c *rpcChild) teamOpen() {
	if c.store == nil {
		return
	}
	h := c.store.teamHub()
	id := c.job.ID
	h.mu.Lock()
	tried := slices.ContainsFunc(h.st.Messages, func(m *teamMessage) bool { return m.To == id && m.Tried })
	h.mu.Unlock()
	if tried {
		held, err := c.teamHeld()
		if c.isClosed() {
			return
		}
		h.mu.Lock()
		h.st.Messages = slices.DeleteFunc(h.st.Messages, func(m *teamMessage) bool {
			if m.To != id || !m.Tried {
				return false
			}
			// An omp that cannot say keeps what it acknowledged.
			found := held[m.ID] || err != nil && m.Acked
			if !found {
				m.Acked = false
			}
			return found
		})
		h.saveLocked()
		h.mu.Unlock()
	}
	c.mu.Lock()
	c.teamOpened = true
	c.mu.Unlock()
	goSync(func() { h.pump(id) })
	h.watchOverlaps()
	c.job.mu.RLock()
	plain := c.job.Sync == nil
	monitor := c.job.monitorDone
	c.job.mu.RUnlock()
	// A synced job says when it ends; a plain one ends with its process.
	if plain && monitor != nil {
		go func() {
			<-monitor
			c.store.teamEnded(c.job)
		}()
	}
}

func teamMessageIDs(text string, found map[string]bool) {
	for _, line := range strings.Split(text, "\n") {
		if rest, ok := strings.CutPrefix(line, teamHeader); ok {
			id, _, _ := strings.Cut(rest, " ")
			found[id] = true
		}
	}
}

// teamHeld are the ids of the messages the session has stored.
func (c *rpcChild) teamHeld() (map[string]bool, error) {
	frame, err := c.command(map[string]any{"type": "get_branch_messages"}, rpcAckTimeout, false)
	if err != nil {
		return nil, err
	}
	var data struct {
		Messages []struct {
			Text string `json:"text"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(frame.Data, &data); err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, m := range data.Messages {
		teamMessageIDs(m.Text, held)
	}
	return held, nil
}

// teamSeen drops the messages omp says it has taken into its session.
func (c *rpcChild) teamSeen(message json.RawMessage) {
	var msg rpcMessage
	if c.store == nil || json.Unmarshal(message, &msg) != nil || msg.Role != "user" {
		return
	}
	found := map[string]bool{}
	teamMessageIDs(userText(msg.Content), found)
	if len(found) == 0 {
		return
	}
	h := c.store.teamHub()
	h.mu.Lock()
	defer h.mu.Unlock()
	before := len(h.st.Messages)
	h.st.Messages = slices.DeleteFunc(h.st.Messages, func(m *teamMessage) bool { return m.To == c.job.ID && found[m.ID] })
	if len(h.st.Messages) != before {
		h.saveLocked()
	}
}

// pump sends a job what waits for it, in order, one at a time.
func (h *teamHub) pump(jobID string) {
	h.mu.Lock()
	if h.pumping[jobID] {
		h.again[jobID] = true
		h.mu.Unlock()
		return
	}
	h.pumping[jobID] = true
	for {
		h.again[jobID] = false
		child := h.liveChild(jobID)
		var next *teamMessage
		if child != nil {
			for _, m := range h.st.Messages {
				if m.To == jobID && h.sentOn[m.ID] != child {
					next = m
					break
				}
			}
		}
		sent := false
		if next != nil {
			next.Tried = true
			if h.saveLocked() == nil {
				h.mu.Unlock()
				command := child.promptCommand(next.Text, nil)
				command["streamingBehavior"] = "followUp"
				_, err := child.command(command, teamAckTimeout, false)
				h.mu.Lock()
				// Written but not yet acknowledged, it is on this omp's input, so it is not sent to this
				// omp again: the next one is asked what it holds.
				if sent = err == nil || errors.Is(err, errAckTimeout); sent {
					h.sentOn[next.ID] = child
				}
				if err == nil {
					next.Acked = true
					h.saveLocked()
				} else {
					log.Printf("job %s: team message %s was not acknowledged: %v", jobID, next.ID, err)
				}
			}
		}
		if !sent && !h.again[jobID] {
			break
		}
	}
	delete(h.pumping, jobID)
	delete(h.again, jobID)
	h.mu.Unlock()
}

func (h *teamHub) liveChild(jobID string) *rpcChild {
	j := h.store.get(jobID)
	if j == nil {
		return nil
	}
	if standing, _ := j.teamStanding(); standing != "live" {
		return nil
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.rpc
}

func (h *teamHub) waitingLocked(jobID string) int {
	n := 0
	for _, m := range h.st.Messages {
		if m.To == jobID {
			n++
		}
	}
	return n
}

// noticeLocked queues what the hub has to tell a job, and reports whether it did.
func (h *teamHub) noticeLocked(jobID, format string, args ...any) bool {
	j := h.store.get(jobID)
	if j == nil {
		return false
	}
	if standing, _ := j.teamStanding(); standing == "finished" || standing == "deaf" || h.waitingLocked(jobID) >= teamKeptPerReceiver {
		return false
	}
	id := teamID("tm_")
	text := teamHeader + id + " from the Supervisor hub. Not written by the user or by an agent.]\n" + fmt.Sprintf(format, args...)
	h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: jobID, Text: text})
	return true
}

// teamEnded settles what was open with a job that takes no more input.
func (s *JobStore) teamEnded(j *Job) {
	h := s.teamHub()
	peer := peerOf(j)
	h.mu.Lock()
	defer h.mu.Unlock()
	if standing, _ := j.teamStanding(); standing != "finished" {
		return
	}
	id := j.ID
	unread := map[string]int{}
	before := len(h.st.Messages)
	var missed []string
	h.st.Messages = slices.DeleteFunc(h.st.Messages, func(m *teamMessage) bool {
		if m.To == id {
			if m.Parent {
				_, body, _ := strings.Cut(m.Text, "\n")
				body, _ = headCut(body, 500)
				missed = append(missed, fmt.Sprintf("A message from this session was not delivered, because the job ended before it took it: %q", body))
			}
			if m.From != "" && m.Question == "" {
				unread[m.From]++
			}
			return true
		}
		return false
	})
	var touched []string
	if len(missed) > 0 {
		j.mu.Lock()
		j.Sync.addWarningsLocked("", missed...)
		j.mu.Unlock()
		s.save(j)
	}
	for from, n := range unread {
		h.noticeLocked(from, "%s finished before it read %d of your messages.", peer.label(), n)
		touched = append(touched, from)
	}
	if before != len(h.st.Messages) {
		h.saveLocked()
	}
	for _, to := range touched {
		goSync(func() { h.pump(to) })
	}
	select {
	case h.ended <- struct{}{}:
	default:
	}
}

// teamHolds reports that a message of the parent has to wait in the store: the job cannot take it
// yet, or one sent before it still waits.
func (s *JobStore) teamHolds(jobID, phase string) bool {
	switch phase {
	case syncWaiting, syncPreparing, syncSetup, syncReconnecting:
		return true
	case syncWorking:
		h := s.teamHub()
		h.mu.Lock()
		defer h.mu.Unlock()
		return slices.ContainsFunc(h.st.Messages, func(m *teamMessage) bool { return m.To == jobID && m.Parent && !m.Acked })
	}
	return false
}

// keepSteer stores a message of the parent, to be sent once after the job's first prompt, in order
// with what else waits for it.
func (s *JobStore) keepSteer(j *Job, phase, mode, text string, source *PromptSource) (map[string]any, error) {
	h := s.teamHub()
	id := teamID("tm_")
	head := teamHeader + id + " from the session that started you, sent while you could not take it."
	if source != nil {
		head += fmt.Sprintf(" It is from %q, an agent.", teamName(source.From))
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if standing, ended := j.teamStanding(); standing == "finished" {
		return nil, fmt.Errorf("job %s is %s; send the message again, which continues it", j.ID, ended)
	}
	if h.waitingLocked(j.ID) >= teamKeptPerReceiver {
		return nil, fmt.Errorf("job %s already has %d messages waiting", j.ID, teamKeptPerReceiver)
	}
	h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: j.ID, Parent: true, Text: head + "]\n" + text})
	if err := h.saveLocked(); err != nil {
		h.st.Messages = h.st.Messages[:len(h.st.Messages)-1]
		return nil, fmt.Errorf("the message could not be saved, so it is not kept: %w", err)
	}
	goSync(func() { h.pump(j.ID) })
	return map[string]any{
		"job_id": j.ID, "id": j.ID, "delivered": false, "kept": true, "mode": mode,
		"note": fmt.Sprintf("kept: job %s is %s. The message is delivered once, when its agent takes input; you are told if the job ends first.", j.ID, phase),
	}, nil
}

// teamResume takes up after a restart what was open.
func (s *JobStore) teamResume() {
	h := s.teamHub()
	h.mu.Lock()
	var ended []*Job
	for _, m := range h.st.Messages {
		if j := s.get(m.To); j != nil {
			ended = append(ended, j)
		}
	}
	h.mu.Unlock()
	for _, j := range ended {
		s.teamEnded(j)
	}
	h.resumeQuestions()
}

func teamLimits() (messages, questions int) {
	messages, questions = 30, 10
	if m, q, ok := strings.Cut(os.Getenv("SUPERVISOR_TEAM_LIMIT"), "/"); ok {
		a, errA := strconv.Atoi(strings.TrimSpace(m))
		b, errB := strconv.Atoi(strings.TrimSpace(q))
		if errA == nil && errB == nil && a >= 0 && b >= 0 {
			return a, b
		}
	}
	return messages, questions
}

// takeLocked counts one use of a sender's limit, or says when the next is free.
func takeLocked(used *map[string][]time.Time, jobID, what string, limit int) (teamReply, bool) {
	now := time.Now()
	if *used == nil {
		*used = map[string][]time.Time{}
	}
	// What is older than the window counts for nothing, so a job that is gone leaves nothing behind.
	maps.DeleteFunc(*used, func(_ string, at []time.Time) bool { return len(at) == 0 || now.Sub(at[len(at)-1]) >= teamLimitWindow })
	recent := slices.DeleteFunc((*used)[jobID], func(at time.Time) bool { return now.Sub(at) >= teamLimitWindow })
	if len(recent) >= limit {
		(*used)[jobID] = recent
		free := now.Add(teamLimitWindow)
		if len(recent) > 0 {
			free = recent[len(recent)-max(limit, 1)].Add(teamLimitWindow)
		}
		return teamRefuse("not sent: a job may send %d %s in %s; the next is free again at %s. SUPERVISOR_TEAM_LIMIT on the hub sets the limit.",
			limit, what, "10 minutes", free.UTC().Format(time.RFC3339)), false
	}
	(*used)[jobID] = append(recent, now)
	return teamReply{}, true
}

// hostToolCall serves a call of the tool. The job whose output carried it is the sender.
func (c *rpcChild) hostToolCall(frame rpcFrame) {
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	if c.calls == nil {
		c.calls = map[string]context.CancelFunc{}
	}
	c.calls[frame.ID] = cancel
	c.mu.Unlock()
	goSync(func() {
		defer func() {
			c.mu.Lock()
			delete(c.calls, frame.ID)
			c.mu.Unlock()
			cancel()
		}()
		go func() {
			select {
			case <-c.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		reply := c.serveTeam(ctx, frame)
		delivered := false
		if ctx.Err() == nil {
			line, err := json.Marshal(map[string]any{
				"type": "host_tool_result", "id": frame.ID, "isError": reply.failed,
				"result": map[string]any{"content": []rpcContent{{Type: "text", Text: reply.text}}},
			})
			delivered = err == nil && c.writeFrame(append(line, '\n')) == nil
		}
		if reply.sent != nil {
			reply.sent(delivered)
		}
	})
}

func (c *rpcChild) cancelToolCall(id string) {
	c.mu.Lock()
	cancel := c.calls[id]
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *rpcChild) serveTeam(ctx context.Context, frame rpcFrame) teamReply {
	sender := c.job
	sender.mu.RLock()
	member := sender.teamToolLocked()
	sender.mu.RUnlock()
	if frame.ToolName != teamToolName || !member || c.store == nil {
		return teamRefuse("this job has no tool %q", frame.ToolName)
	}
	var args teamArgs
	if err := json.Unmarshal(frame.Arguments, &args); err != nil {
		return teamRefuse("the arguments are not valid: %v", err)
	}
	if standing, _ := sender.teamStanding(); standing == "finished" {
		return teamRefuse("this job has ended")
	}
	var reply teamReply
	switch args.Op {
	case "list":
		reply = c.store.teamList(sender)
	case "send", "ask":
		args.To = strings.TrimSpace(args.To)
		switch {
		case strings.TrimSpace(args.Message) == "":
			return teamRefuse("message is required")
		case len(args.Message) > maxDeliveryTextBytes:
			return teamRefuse("message is %d bytes; limit is %d", len(args.Message), maxDeliveryTextBytes)
		}
		if args.Op == "send" {
			reply = c.store.teamSend(sender, args)
		} else {
			reply = c.store.teamAsk(ctx, sender, args)
		}
	case "answer":
		if strings.TrimSpace(args.Message) == "" || len(args.Message) > maxDeliveryTextBytes {
			return teamRefuse("message is required, at most %d bytes", maxDeliveryTextBytes)
		}
		reply = c.store.teamAnswer(sender, strings.TrimSpace(args.Question), args.Message)
	default:
		return teamRefuse("op is list, send, ask or answer")
	}
	return reply
}

// canBeAsked reports a job that has the tool to answer with, or has not started to say otherwise.
func (j *Job) canBeAsked() bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.teamToolLocked()
}

func (s *JobStore) teamList(sender *Job) teamReply {
	var out strings.Builder
	if s.parentAgent(sender) != nil {
		out.WriteString("- parent: the session that started you\n")
	} else {
		out.WriteString("- parent: the session that started you; it is not registered, so a message is kept with your job and cannot be asked\n")
	}
	tails, _ := s.family(sender)
	finished := 0
	for _, peer := range slices.Backward(tails) {
		standing, phase := peer.job.teamStanding()
		state := "working"
		switch standing {
		case "finished":
			if finished++; finished > 20 {
				continue
			}
			state = "finished (" + phase + ")"
		case "kept":
			state = "running (" + phase + "); a message is kept until it works"
		case "deaf":
			state = "running; it takes no messages"
		}
		if (standing == "live" || standing == "kept") && !peer.job.canBeAsked() {
			state += "; it has no team tool and cannot be asked"
		}
		fmt.Fprintf(&out, "- %s %q: %s\n", peer.job.ID, peer.name, state)
	}
	return teamReply{text: out.String()}
}

// teamFinished is what a job gets for messaging one that has finished.
func teamFinished(peer teamPeer, what, caller string) teamReply {
	report, truncated := peer.job.getReport(teamReportChars)
	peer.job.mu.RLock()
	// A report of the hub's can quote a host, which the asking job's caller may not be allowed to know.
	if peer.job.ReportFrom != "" {
		report = viewFor(callerIdentity{Name: caller}).text(hostNote{peer.job.ReportFrom, report})
	}
	status, branch := peer.job.Status, ""
	if st := peer.job.Sync; st != nil {
		branch = st.ResultBranch
		if status == "running" && st.Pending != nil {
			status = st.Pending.Status + ", its work is still being collected"
		}
	}
	peer.job.mu.RUnlock()
	var out strings.Builder
	fmt.Fprintf(&out, "%s %s\nstatus: %s\n", peer.label(), what, status)
	if branch != "" {
		fmt.Fprintf(&out, "branch: %s\n", branch)
	}
	if report != "" {
		out.WriteString("report (written by that agent):\n" + teamQuote(report))
		if truncated {
			out.WriteString("\n> [cut]")
		}
	}
	return teamReply{text: out.String()}
}

const teamWakeRule = "has finished, so nothing was sent; only the parent session can wake it."

// teamCompose writes a message of an agent: the hub's line, then the sender's text.
func teamCompose(id string, from teamPeer, about, body string) string {
	return teamHeader + id + " from job " + from.job.ID + " (\"" + from.name + "\")" + about +
		". Written by an agent, not by the user." + "]\n" + teamQuote(body)
}

func (s *JobStore) teamSend(sender *Job, args teamArgs) teamReply {
	h := s.teamHub()
	from := peerOf(sender)
	sender.mu.RLock()
	caller := sender.Caller
	sender.mu.RUnlock()
	limit, _ := teamLimits()
	if args.To == "parent" {
		h.mu.Lock()
		refused, ok := takeLocked(&h.st.Sent, sender.ID, "messages", limit)
		if ok {
			h.saveLocked()
		}
		h.mu.Unlock()
		if !ok {
			return refused
		}
		id := teamID("tm_")
		return s.teamToParent(from, id, teamCompose(id, from, "", args.Message), len(args.Message))
	}
	peer, err := s.teamTarget(sender, args.To)
	if err != nil {
		return teamRefuse("%v", err)
	}
	standing, phase := peer.job.teamStanding()
	switch standing {
	case "finished":
		return teamFinished(peer, teamWakeRule, caller)
	case "deaf":
		return teamRefuse("%s runs in print mode and takes no messages", peer.label())
	}
	id := teamID("tm_")
	text := teamCompose(id, from, "", args.Message)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.waitingLocked(peer.job.ID) >= teamKeptPerReceiver {
		return teamRefuse("not sent: %s already has %d messages waiting", peer.label(), teamKeptPerReceiver)
	}
	if refused, ok := takeLocked(&h.st.Sent, sender.ID, "messages", limit); !ok {
		return refused
	}
	h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: peer.job.ID, From: sender.ID, Text: text})
	if err := h.saveLocked(); err != nil {
		h.st.Messages = h.st.Messages[:len(h.st.Messages)-1]
		return teamRefuse("not sent: the Supervisor could not save it: %v", err)
	}
	goSync(func() { h.pump(peer.job.ID) })
	if standing == "kept" {
		return teamText("kept for %s, which is %s; it is delivered once that job works.", peer.label(), phase)
	}
	return teamText("sent to %s; it reads it when its current work allows.", peer.label())
}

// teamToParent queues a message for the session that started the job, or keeps it with the job.
// written is how much of it the sender wrote.
func (s *JobStore) teamToParent(from teamPeer, id, text string, written int) teamReply {
	why := "the parent session is not registered"
	if ag := s.parentAgent(from.job); ag != nil {
		mode := "follow_up"
		if slices.Contains(ag.Capabilities, "aside") {
			mode = "aside"
		}
		_, _, err := globalAgents.enqueueSized(teamQueuedBytes, ag.ID, text, mode, "job "+from.job.ID, teamSource(from), id, false)
		if err == nil {
			return teamText("sent to the parent session.")
		}
		why = fmt.Sprintf("the parent session's queue did not take it (%v)", err)
		log.Printf("job %s: team message for the parent session was not queued: %v", from.job.ID, err)
	}
	if err := s.keepForParent(from.job, text, written); err != nil {
		return teamRefuse("not sent: %s, and %v", why, err)
	}
	return teamText("%s; the message is kept with your job and shown with its result.", why)
}

// keepForParent keeps a message with the job, of what its agent wrote no more in total than one
// message may hold. What does not fit is counted, so the result can say so.
func (s *JobStore) keepForParent(j *Job, text string, written int) error {
	j.mu.Lock()
	st := j.Sync
	if st == nil {
		j.mu.Unlock()
		return errors.New("this job keeps no messages")
	}
	if len(st.Mail) >= teamKeptPerReceiver || st.MailBytes+written > maxDeliveryTextBytes {
		st.MailLeftOut++
		j.mu.Unlock()
		s.save(j)
		return fmt.Errorf("it cannot be kept: a job keeps at most %d messages of %d bytes in total for the parent session", teamKeptPerReceiver, maxDeliveryTextBytes)
	}
	st.Mail = append(st.Mail, text)
	st.MailBytes += written
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		j.mu.Lock()
		if i := slices.Index(st.Mail, text); i >= 0 {
			st.Mail = slices.Delete(st.Mail, i, i+1)
			st.MailBytes -= written
		}
		j.mu.Unlock()
		return fmt.Errorf("it could not be saved: %w", err)
	}
	return nil
}

// mailLocked is what the job's result shows of its messages for the parent session. j.mu is held.
func (j *Job) mailLocked() []string {
	st := j.Sync
	if st == nil || len(st.Mail) == 0 && st.MailLeftOut == 0 {
		return nil
	}
	mail := slices.Clone(st.Mail)
	if st.MailLeftOut > 0 {
		mail = append(mail, fmt.Sprintf("(%d more messages of the job were left out: it keeps %d bytes in total for this session.)", st.MailLeftOut, maxDeliveryTextBytes))
	}
	return mail
}
