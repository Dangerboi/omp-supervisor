package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

const (
	teamWaitDefault = 120
	teamWaitMost    = 600
)

var teamPoll = 100 * time.Millisecond

type teamQuestion struct {
	ID   string `json:"id"`
	From string `json:"from"`
	// To is a job id, or "parent" with the registry's delivery that carries the question. Event and Text
	// queue it again, without doubling it, when a restart came between.
	To       string `json:"to"`
	Agent    string `json:"agent,omitempty"`
	Delivery string `json:"delivery,omitempty"`
	Event    string `json:"event,omitempty"`
	Text     string `json:"text,omitempty"`
	// Answer is set once answered, until the asker's call has it.
	Answer string `json:"answer,omitempty"`
}

func (h *teamHub) questionLocked(id string) *teamQuestion {
	if i := slices.IndexFunc(h.st.Questions, func(q *teamQuestion) bool { return q.ID == id }); i >= 0 {
		return h.st.Questions[i]
	}
	return nil
}

// dropQuestionLocked forgets a question, and its message when that still waits.
func (h *teamHub) dropQuestionLocked(id string) {
	h.st.Messages = slices.DeleteFunc(h.st.Messages, func(m *teamMessage) bool { return m.Question == id })
	h.st.Questions = slices.DeleteFunc(h.st.Questions, func(q *teamQuestion) bool { return q.ID == id })
}

// ringLocked is the chain of waiting questions from one job to another, which a question back would
// close.
func (h *teamHub) ringLocked(from, to string) []string {
	seen := map[string]bool{}
	var walk func(string) []string
	walk = func(at string) []string {
		if at == to {
			return []string{at}
		}
		if seen[at] {
			return nil
		}
		seen[at] = true
		for _, q := range h.st.Questions {
			if q.From == at && q.Answer == "" && h.waiters[q.ID] != nil && q.To != "parent" {
				if rest := walk(q.To); rest != nil {
					return append([]string{at}, rest...)
				}
			}
		}
		return nil
	}
	return walk(from)
}

// teamAnswerText is an answer as the asker reads it.
func teamAnswerText(who, answer string) string {
	return "answer from " + who + " (written by an agent, not the user):\n" + teamQuote(answer)
}

func (s *JobStore) teamAsk(ctx context.Context, sender *Job, args teamArgs) teamReply {
	h := s.teamHub()
	from := peerOf(sender)
	sender.mu.RLock()
	caller := sender.Caller
	sender.mu.RUnlock()
	wait := int(args.Wait)
	if wait <= 0 {
		wait = teamWaitDefault
	}
	wait = min(wait, teamWaitMost)

	q := &teamQuestion{ID: teamID("q_"), From: sender.ID, To: "parent"}
	var peer teamPeer
	var parent *Agent
	who := "the parent session"
	if args.To == "parent" {
		parent = s.parentAgent(sender)
		if parent == nil || !slices.Contains(parent.Capabilities, "peer_reply_v1") {
			return teamRefuse("the parent session cannot be asked: it is not registered or cannot reply. Use send; the message is shown with your result.")
		}
	} else {
		var err error
		if peer, err = s.teamTarget(sender, args.To); err != nil {
			return teamRefuse("%v", err)
		}
		switch standing, _ := peer.job.teamStanding(); standing {
		case "finished":
			return teamFinished(peer, teamWakeRule, caller)
		}
		if !peer.job.canBeAsked() {
			return teamRefuse("not asked: %s has no team tool, so it cannot answer. Use send.", peer.label())
		}
		q.To, who = peer.job.ID, peer.label()
	}

	id := teamID("tm_")
	about := ", question " + q.ID
	text := teamCompose(id, from, about, args.Message)
	if parent == nil {
		head, body, _ := strings.Cut(text, "]\n")
		text = head + ` Answer with the team tool: op "answer", question "` + q.ID + `". They wait at most ` + seconds(wait) + ".]\n" + body
	}
	_, limit := teamLimits()
	answered := make(chan string, 1)

	h.mu.Lock()
	if parent == nil {
		if ring := h.ringLocked(q.To, q.From); ring != nil {
			h.mu.Unlock()
			return teamRefuse("not asked: that would close a ring of jobs that wait for each other: %s -> %s. Send a message instead, or answer first.", q.From, strings.Join(ring, " -> "))
		}
		if h.waitingLocked(q.To) >= teamKeptPerReceiver {
			h.mu.Unlock()
			return teamRefuse("not asked: %s already has %d messages waiting", who, teamKeptPerReceiver)
		}
	}
	if refused, ok := takeLocked(&h.st.Asked, sender.ID, "questions", limit); !ok {
		h.mu.Unlock()
		return refused
	}
	if parent != nil {
		q.Agent, q.Event, q.Text = parent.ID, id, text
	} else {
		h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: q.To, From: sender.ID, Question: q.ID, Text: text})
	}
	h.st.Questions = append(h.st.Questions, q)
	h.waiters[q.ID] = answered
	err := h.saveLocked()
	if err == nil && parent != nil {
		if err = h.queueLocked(q, from); err == nil {
			err = h.saveLocked()
		}
	}
	h.mu.Unlock()
	if err != nil {
		h.forget(q.ID)
		return teamRefuse("not asked: %v", err)
	}
	if parent == nil {
		goSync(func() { h.pump(q.To) })
	}

	goSync(func() { h.follow(q.ID) })

	limitReached := time.NewTimer(time.Duration(wait) * teamSecond)
	defer limitReached.Stop()
	select {
	case answer := <-answered:
		return h.hand(q.ID, teamAnswered(answer))
	case <-ctx.Done():
		h.leave(q.ID)
		return teamRefuse("canceled")
	case <-limitReached.C:
		// An end the last look missed is still returned.
		h.mu.Lock()
		if open := h.questionLocked(q.ID); open != nil {
			h.settleLocked(open)
		}
		h.mu.Unlock()
		select {
		case answer := <-answered:
			return h.hand(q.ID, teamAnswered(answer))
		default:
		}
		h.leave(q.ID)
		return teamRefuse("No answer within %s. A later answer arrives as a message.", seconds(wait))
	}
}

// queueLocked puts a question for the parent into its queue, once.
func (h *teamHub) queueLocked(q *teamQuestion, from teamPeer) error {
	if globalAgents == nil {
		return errors.New("the session registry is not there")
	}
	d, _, err := globalAgents.enqueueSized(teamQueuedBytes, q.Agent, q.Text, "follow_up", "job "+q.From, teamSource(from), q.Event, true)
	if err == nil {
		q.Delivery = d.ID
	}
	return err
}

func seconds(n int) string {
	return (time.Duration(n) * time.Second).String()
}

// forget drops a question whose end its asker has.
func (h *teamHub) forget(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.waiters, id)
	h.dropQuestionLocked(id)
	h.saveLocked()
}

// hand gives the asker's call its answer; what never reaches omp goes as a message.
func (h *teamHub) hand(id string, reply teamReply) teamReply {
	reply.sent = func(delivered bool) {
		if !delivered {
			h.leave(id)
			return
		}
		h.forget(id)
	}
	return reply
}

// leave stops waiting for a question; what it ends with arrives as a message.
func (h *teamHub) leave(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.waiters, id)
	if q := h.questionLocked(id); q != nil {
		h.settleLocked(q)
	}
}

// follow looks at an open question until it has ended, less often once no call waits for it.
func (h *teamHub) follow(id string) {
	for delay := teamPoll; ; {
		time.Sleep(delay)
		h.mu.Lock()
		q := h.questionLocked(id)
		ended := q == nil || h.settleLocked(q)
		waited := h.waiters[id] != nil
		h.mu.Unlock()
		if ended {
			return
		}
		delay = min(delay*2, 20*teamPoll)
		if waited {
			delay = teamPoll
		}
	}
}

// teamParentSilent starts the end of a question the parent session did not answer.
const teamParentSilent = "The parent session did not answer: "

// teamAnswered is what a waiting ask returns for the end of its question.
func teamAnswered(end string) teamReply {
	return teamReply{text: end, failed: strings.HasPrefix(end, teamParentSilent)}
}

// settleLocked is the one place a question ends, whatever ends it. It drops it when its asker has
// finished, else gives an end that is known to the call that waits, or to the asker as a message. It
// reports whether the question has ended.
func (h *teamHub) settleLocked(q *teamQuestion) bool {
	asker := h.store.get(q.From)
	finished := asker == nil
	if !finished {
		standing, _ := asker.teamStanding()
		finished = standing == "finished"
	}
	if finished {
		h.dropQuestionLocked(q.ID)
		h.saveLocked()
		return true
	}
	if q.Answer == "" {
		if q.Answer = h.endLocked(q, asker); q.Answer == "" {
			return false
		}
		h.saveLocked()
	}
	if waiting := h.waiters[q.ID]; waiting != nil {
		select {
		case waiting <- q.Answer:
		default:
		}
		return true
	}
	h.dropQuestionLocked(q.ID)
	id := teamID("tm_")
	h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: q.From,
		Text: teamHeader + id + " from the Supervisor hub. Not written by the user. You had stopped waiting for question " + q.ID + ".]\n" + q.Answer})
	h.saveLocked()
	to := q.From
	goSync(func() { h.pump(to) })
	return true
}

// endLocked is how an unanswered question has ended, or "" while it is open.
func (h *teamHub) endLocked(q *teamQuestion, asker *Job) string {
	if q.To == "parent" {
		if q.Delivery == "" && h.queueLocked(q, peerOf(asker)) == nil {
			h.saveLocked()
		}
		var d *Delivery
		if globalAgents != nil {
			d = globalAgents.findDelivery(q.Agent, q.Delivery)
		}
		switch {
		case d == nil:
			return teamParentSilent + "it is gone."
		case d.Status == "failed":
			return teamParentSilent + sanitizeSecretString(firstNonEmpty(d.Error, "it could not be injected")) + "."
		case d.Status == "acked":
			return teamAnswerText("the parent session", d.Result)
		}
		return ""
	}
	receiver := h.store.get(q.To)
	if receiver == nil {
		return "Job " + q.To + " is gone, so it cannot answer."
	}
	receiver.mu.RLock()
	final := receiver.Status != "running"
	receiver.mu.RUnlock()
	// Until its work is collected and landed there is no result to tell.
	if standing, _ := receiver.teamStanding(); standing == "finished" {
		if !final {
			return ""
		}
		asker.mu.RLock()
		caller := asker.Caller
		asker.mu.RUnlock()
		return teamFinished(peerOf(receiver), "finished without answering your question "+q.ID+".", caller).text
	}
	if !receiver.canBeAsked() {
		return peerOf(receiver).label() + " has no team tool, so it cannot answer."
	}
	return ""
}

func (s *JobStore) teamAnswer(sender *Job, question, answer string) teamReply {
	h := s.teamHub()
	from := peerOf(sender)
	h.mu.Lock()
	defer h.mu.Unlock()
	q := h.questionLocked(question)
	if q == nil || q.To != sender.ID || q.Answer != "" {
		return teamRefuse("no open question %q for you: it is answered, or its asker has finished", question)
	}
	asker := s.get(q.From)
	if asker != nil {
		if standing, _ := asker.teamStanding(); standing == "finished" {
			asker = nil
		}
	}
	if asker == nil {
		h.settleLocked(q)
		return teamRefuse("not sent: the job that asked has finished")
	}
	q.Answer = teamAnswerText(from.label(), answer)
	if err := h.saveLocked(); err != nil {
		q.Answer = ""
		return teamRefuse("not sent: the Supervisor could not save it: %v", err)
	}
	h.settleLocked(q)
	return teamText("answer sent.")
}

// resumeQuestions takes up the questions a restart interrupted.
func (h *teamHub) resumeQuestions() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, q := range h.st.Questions {
		id := q.ID
		goSync(func() { h.follow(id) })
	}
}
