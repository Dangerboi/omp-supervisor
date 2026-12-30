package main

// What a job's agent said, and which of its turns it was said in.

import (
	"cmp"
	"encoding/json"
	"strings"
	"time"
)

const teamAddedLine = "--- added while answering a message that was not from the parent ---"

// said is what an agent left behind: its report, and what it added while it answered what was not of
// its task.
type said struct {
	Report string `json:"report,omitempty"`
	Added  string `json:"added,omitempty"`
}

// parts are the texts to show, what was added under its own line.
func (s said) parts() (parts []string) {
	if s.Report != "" {
		parts = append(parts, s.Report)
	}
	if s.Added != "" {
		parts = append(parts, teamAddedLine+"\n"+s.Added)
	}
	return parts
}

func (s said) shown() string { return strings.Join(s.parts(), "\n\n") }

// or is s, with what was said before where s says nothing.
func (s said) or(before said) said {
	return said{cmp.Or(s.Report, before.Report), cmp.Or(s.Added, before.Added)}
}

// insteadOf is what comes back after a turn that did not finish: what was added before it replaces
// the turn's, also with nothing, and the turn's report stays only where there was none before.
func (before said) insteadOf(cut said) said {
	return said{cmp.Or(before.Report, cut.Report), before.Added}
}

func (j *Job) saidLocked() said { return said{j.Report, j.Added} }

func (j *Job) setSaidLocked(s said) { j.Report, j.Added = s.Report, s.Added }

const teamFromParent = " from the session that started you"

// teamAside reports a message the hub sent that asks nothing of the job's task: any but the parent's.
// The launcher reads the same header for its own record: TEAM_ASIDE in client/omp-rpc-host.mjs.
func teamAside(text string) bool {
	rest, ok := strings.CutPrefix(text, teamHeader)
	id, from, _ := strings.Cut(rest, " ")
	return ok && id != "" && !strings.HasPrefix(" "+from, teamFromParent)
}

// messageEnded follows a message omp has finished. It comes before the message's text is noted,
// because what was asked decides where a reply goes.
func (c *rpcChild) messageEnded(message rpcMessage) {
	c.noteTaken(message)
	switch message.Role {
	case "user":
		text := userText(message.Content)
		c.noteAsked(text)
		c.teamSeen(text)
	case "assistant":
		// What was asked so far has had a reply.
		c.mu.Lock()
		c.taskAsked = false
		c.mu.Unlock()
	}
}

// noteAsked records on the job whether what it answers now is of its task. What is said to anything
// else is kept beside the report. One reply to such a message and to a prompt together is the report.
func (c *rpcChild) noteAsked(text string) {
	c.mu.Lock()
	// The launch's own prompt: it answers what the cut off turn did, also when a message joins it
	// before its reply.
	if c.resumingAdded {
		c.resumingAdded, c.taskAsked = false, false
		c.mu.Unlock()
		return
	}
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
