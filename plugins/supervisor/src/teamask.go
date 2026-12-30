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

func (h *teamHub) dropQuestionLocked(id string) {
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
			if q.From == at && h.waiters[q.ID] != nil && q.To != "parent" {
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
func teamAnswerText(who, receiver, answer string) string {
	return "answer from " + who + " (written by an agent, not the user):\n" + teamQuote(namesShownTo(receiver, answer))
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
			return teamFinished(peer, teamWakeRule)
		case "deaf":
			return teamRefuse("%s runs in print mode and takes no messages", peer.label())
		}
		q.To, who = peer.job.ID, peer.label()
	}

	id := teamID("tm_")
	about := ", question " + q.ID
	text := teamCompose(id, from, caller, about, args.Message)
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

	limitReached := time.NewTimer(time.Duration(wait) * teamSecond)
	defer limitReached.Stop()
	tick := time.NewTicker(teamPoll)
	defer tick.Stop()
	for {
		select {
		case answer := <-answered:
			return h.hand(q.ID, teamReply{text: answer})
		case <-ctx.Done():
			h.leave(q.ID)
			return teamRefuse("canceled")
		case <-limitReached.C:
			h.leave(q.ID)
			return teamRefuse("No answer within %s. A later answer arrives as a message.", seconds(wait))
		case <-tick.C:
		}
		if parent != nil {
			d := globalAgents.findDelivery(q.Agent, q.Delivery)
			switch {
			case d == nil:
				h.forget(q.ID)
				return teamRefuse("the parent session is gone, so it cannot answer")
			case d.Status == "failed":
				h.forget(q.ID)
				return teamRefuse("the parent session could not answer: %s", sanitizeSecretString(d.Error))
			case d.Status == "acked":
				h.mu.Lock()
				q.Answer = teamAnswerText(who, caller, d.Result)
				h.saveLocked()
				h.mu.Unlock()
				return h.hand(q.ID, teamReply{text: q.Answer})
			}
		} else if standing, _ := peer.job.teamStanding(); standing == "finished" {
			// A synced job's work is still being collected; the result is told once it is there.
			peer.job.mu.RLock()
			final := peer.job.Status != "running"
			peer.job.mu.RUnlock()
			if !final {
				continue
			}
			h.mu.Lock()
			late := q.Answer
			h.mu.Unlock()
			if late != "" {
				return h.hand(q.ID, teamReply{text: late})
			}
			h.forget(q.ID)
			return teamFinished(peer, "finished without answering.")
		}
	}
}

// queueLocked puts a question for the parent into its queue, once.
func (h *teamHub) queueLocked(q *teamQuestion, from teamPeer) error {
	if globalAgents == nil {
		return errors.New("the session registry is not there")
	}
	d, _, err := globalAgents.enqueueEventWithReply(q.Agent, q.Text, "follow_up", "job "+q.From, teamSource(from), q.Event, true)
	if err == nil {
		q.Delivery = d.ID
	}
	return err
}

func seconds(n int) string {
	return (time.Duration(n) * time.Second).String()
}

// forget drops a question and, when it was not read yet, the message that carries it.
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

// leave stops waiting for a question that stays open, so that its answer arrives as a message.
func (h *teamHub) leave(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.waiters, id)
	q := h.questionLocked(id)
	if q == nil {
		return
	}
	if q.Answer != "" {
		h.lateLocked(q, q.Answer)
	} else if q.To == "parent" {
		h.watchLocked(q.ID)
	}
}

// lateLocked turns an answer nobody waits for into a message to the asker, and closes the question.
func (h *teamHub) lateLocked(q *teamQuestion, answer string) {
	asker := h.store.get(q.From)
	h.dropQuestionLocked(q.ID)
	if asker == nil {
		h.saveLocked()
		return
	}
	if standing, _ := asker.teamStanding(); standing != "finished" {
		id := teamID("tm_")
		h.st.Messages = append(h.st.Messages, &teamMessage{ID: id, To: q.From,
			Text: teamHeader + id + " from the Supervisor hub. Not written by the user. You had stopped waiting for question " + q.ID + ".]\n" + answer})
	}
	h.saveLocked()
	to := q.From
	goSync(func() { h.pump(to) })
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
		h.dropQuestionLocked(q.ID)
		h.saveLocked()
		return teamRefuse("not sent: the job that asked has finished")
	}
	asker.mu.RLock()
	caller := asker.Caller
	asker.mu.RUnlock()
	text := teamAnswerText(from.label(), caller, answer)
	h.st.Messages = slices.DeleteFunc(h.st.Messages, func(m *teamMessage) bool { return m.Question == q.ID })
	if waiting := h.waiters[q.ID]; waiting != nil {
		q.Answer = text
		if err := h.saveLocked(); err != nil {
			q.Answer = ""
			return teamRefuse("not sent: the Supervisor could not save it: %v", err)
		}
		delete(h.waiters, q.ID)
		waiting <- text
	} else {
		h.lateLocked(q, text)
	}
	return teamText("answer sent.")
}

// watchLocked waits for the parent's reply to a question whose asker stopped waiting.
func (h *teamHub) watchLocked(id string) {
	if h.watched[id] {
		return
	}
	h.watched[id] = true
	goSync(func() {
		defer func() {
			h.mu.Lock()
			delete(h.watched, id)
			h.mu.Unlock()
		}()
		for delay := teamPoll; ; delay = min(delay*2, 20*teamPoll) {
			time.Sleep(delay)
			if done := h.watchStep(id); done {
				return
			}
		}
	})
}

func (h *teamHub) watchStep(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	q := h.questionLocked(id)
	if q == nil {
		return true
	}
	asker := h.store.get(q.From)
	if asker == nil {
		return true
	}
	if standing, _ := asker.teamStanding(); standing == "finished" {
		h.dropQuestionLocked(id)
		h.saveLocked()
		return true
	}
	if q.Delivery == "" {
		if err := h.queueLocked(q, peerOf(asker)); err == nil {
			h.saveLocked()
		}
	}
	var d *Delivery
	if globalAgents != nil {
		d = globalAgents.findDelivery(q.Agent, q.Delivery)
	}
	if d != nil && d.Status != "acked" && d.Status != "failed" {
		return false
	}
	asker.mu.RLock()
	caller := asker.Caller
	asker.mu.RUnlock()
	why := errors.New("the parent session is gone")
	if d != nil && d.Status == "acked" {
		h.lateLocked(q, teamAnswerText("the parent session", caller, d.Result))
		return true
	}
	if d != nil {
		why = errors.New("it could not be injected")
	}
	h.lateLocked(q, "The parent session did not answer: "+why.Error()+".")
	return true
}

// resumeQuestions takes up the questions a restart interrupted: no call waits for any of them.
func (h *teamHub) resumeQuestions() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, q := range slices.Clone(h.st.Questions) {
		switch {
		case h.waiters[q.ID] != nil:
		case q.Answer != "":
			h.lateLocked(q, q.Answer)
		case q.To == "parent":
			h.watchLocked(q.ID)
		}
	}
}
