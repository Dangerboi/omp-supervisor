package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	idempotencyKeyMaxBytes = 256
	idempotencyFormat      = 1

	idempotencyLaunching     = "launching"
	idempotencyLaunched      = "launched"
	idempotencyIndeterminate = "indeterminate"
	// The caller gave the launch up: it starts nothing any more, and what it started is canceled.
	idempotencyRevoked = "revoked"
)

var idempotencyInflightWait = 30 * time.Second

type idempotencyKind string

const (
	idempotencyRun      idempotencyKind = "run"
	idempotencySchedule idempotencyKind = "schedule"
)

func (k idempotencyKind) noun() string {
	if k == idempotencySchedule {
		return "schedule"
	}
	return "job"
}

type idempotencyRecord struct {
	Format      int             `json:"format"`
	Kind        idempotencyKind `json:"kind"`
	Scope       string          `json:"scope"`
	Key         string          `json:"key"`
	Fingerprint string          `json:"fingerprint"`
	State       string          `json:"state"`
	ResultID    string          `json:"result_id,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type idempotencyLookup func(kind idempotencyKind, scope, key string) string

type IdempotencyStore struct {
	mu      sync.Mutex
	dir     string
	lookup  idempotencyLookup
	records map[string]*idempotencyRecord

	inflight map[string]chan struct{}
}

var globalIdempotency *IdempotencyStore

func newIdempotencyStore(baseDir string, lookup idempotencyLookup) (*IdempotencyStore, error) {
	dir := filepath.Join(baseDir, "idempotency")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create idempotency dir: %w", err)
	}
	s := &IdempotencyStore{dir: dir, lookup: lookup, records: make(map[string]*idempotencyRecord), inflight: make(map[string]chan struct{})}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			log.Printf("Warning: unreadable idempotency record %s: %v", name, err)
			continue
		}
		var rec idempotencyRecord
		if err := json.Unmarshal(data, &rec); err != nil || rec.Key == "" || rec.Kind == "" {
			log.Printf("Warning: skipping invalid idempotency record %s: %v", name, err)
			continue
		}
		id := strings.TrimSuffix(name, ".json")
		if id != idempotencyRecordID(rec.Kind, rec.Scope, rec.Key) {
			log.Printf("Warning: skipping idempotency record %s: name does not match its kind, scope and key", name)
			continue
		}
		if rec.State == idempotencyLaunching {
			s.recoverLocked(id, &rec)
		}
		s.records[id] = &rec
	}
	return s, nil
}

func supervisorIdempotencyLookup(kind idempotencyKind, scope, key string) string {
	switch kind {
	case idempotencyRun:
		if globalStore != nil {
			if job := globalStore.findByIdempotencyKey(scope, key); job != nil {
				return job.ID
			}
		}
	case idempotencySchedule:
		if globalSchedules != nil {
			return globalSchedules.findByIdempotencyKey(scope, key)
		}
	}
	return ""
}

func (s *IdempotencyStore) recoverLocked(id string, rec *idempotencyRecord) {
	if resultID := s.lookup(rec.Kind, rec.Scope, rec.Key); resultID != "" {
		rec.State, rec.ResultID = idempotencyLaunched, resultID
	} else {
		rec.State = idempotencyIndeterminate
	}
	rec.UpdatedAt = time.Now()
	if err := s.persistLocked(id, rec); err != nil {
		log.Printf("Warning: failed to settle idempotency record %s: %v", id, err)
	}
}

func idempotencyRecordID(kind idempotencyKind, scope, key string) string {
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + scope + "\x00" + key))
	return hex.EncodeToString(sum[:20])
}

func (s *IdempotencyStore) persistLocked(id string, rec *idempotencyRecord) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, id+".json")
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, data, 0600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(s.dir)
}

func (s *IdempotencyStore) begin(ctx context.Context, kind idempotencyKind, scope, key, fingerprint string) (resultID string, fresh bool, err error) {
	id := idempotencyRecordID(kind, scope, key)
	timeout := time.NewTimer(idempotencyInflightWait)
	defer timeout.Stop()
	for {
		s.mu.Lock()
		rec := s.records[id]
		if rec == nil {
			now := time.Now()
			rec = &idempotencyRecord{Format: idempotencyFormat, Kind: kind, Scope: scope, Key: key, Fingerprint: fingerprint, State: idempotencyLaunching, CreatedAt: now, UpdatedAt: now}
			if err := s.persistLocked(id, rec); err != nil {
				s.mu.Unlock()
				return "", false, fmt.Errorf("cannot reserve idempotency_key: %v", err)
			}
			s.records[id] = rec
			s.inflight[id] = make(chan struct{})
			s.mu.Unlock()
			return "", true, nil
		}
		if rec.State == idempotencyRevoked {
			s.mu.Unlock()
			return "", false, fmt.Errorf("idempotency_key %q was canceled; nothing was started", key)
		}
		if rec.Fingerprint != fingerprint {
			suffix := ""
			if rec.ResultID != "" {
				suffix = " (" + kind.noun() + " " + rec.ResultID + ")"
			}
			s.mu.Unlock()
			return "", false, fmt.Errorf("idempotency_key %q was already used for %s with different arguments%s; use a new key for a different %s", key, kind, suffix, kind.noun())
		}
		switch rec.State {
		case idempotencyLaunched:
			s.mu.Unlock()
			return rec.ResultID, false, nil
		case idempotencyLaunching:
			settled := s.inflight[id]
			s.mu.Unlock()
			busy := fmt.Errorf("a %s call with idempotency_key %q is still in progress; repeat the same call shortly", kind, key)
			if settled == nil {
				return "", false, busy
			}
			select {
			case <-settled:
				continue
			case <-ctx.Done():
				return "", false, busy
			case <-timeout.C:
				return "", false, busy
			}
		default:
			s.mu.Unlock()
			return "", false, fmt.Errorf("the %s call with idempotency_key %q was interrupted by a Supervisor restart before its %s was recorded, so it may or may not have taken effect; inspect jobs, then use a new key", kind, key, kind.noun())
		}
	}
}

// finish records what the key launched. revoked says that the caller gave it up meanwhile.
func (s *IdempotencyStore) finish(kind idempotencyKind, scope, key, resultID string) (revoked bool) {
	id := idempotencyRecordID(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishLocked(id, kind, key, resultID)
}

func (s *IdempotencyStore) finishLocked(id string, kind idempotencyKind, key, resultID string) (revoked bool) {
	defer s.settleLocked(id)
	rec := s.records[id]
	if rec == nil {
		return false
	}
	revoked = rec.State == idempotencyRevoked
	if !revoked {
		rec.State = idempotencyLaunched
	}
	rec.ResultID, rec.UpdatedAt = resultID, time.Now()
	if err := s.persistLocked(id, rec); err != nil {
		log.Printf("Warning: failed to record idempotency_key %q for %s %s: %v", key, kind.noun(), resultID, err)
	}
	return revoked
}

func (s *IdempotencyStore) abort(kind idempotencyKind, scope, key string) {
	id := idempotencyRecordID(kind, scope, key)
	persisted := s.lookup(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if persisted != "" {
		s.finishLocked(id, kind, key, persisted)
		return
	}
	defer s.settleLocked(id)
	if rec := s.records[id]; rec != nil && rec.State == idempotencyRevoked {
		return
	}
	delete(s.records, id)
	if err := os.Remove(filepath.Join(s.dir, id+".json")); err != nil && !os.IsNotExist(err) {
		log.Printf("Warning: failed to release idempotency_key %q: %v", key, err)
	}
}

// prune forgets the keys of one kind that begin with prefix and were last touched before before.
// A launch still under way keeps its record.
func (s *IdempotencyStore) prune(kind idempotencyKind, prefix string, before time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, rec := range s.records {
		if rec.Kind != kind || !strings.HasPrefix(rec.Key, prefix) || !rec.UpdatedAt.Before(before) || s.inflight[id] != nil {
			continue
		}
		if err := os.Remove(filepath.Join(s.dir, id+".json")); err != nil && !os.IsNotExist(err) {
			log.Printf("Warning: failed to forget idempotency_key %q: %v", rec.Key, err)
			continue
		}
		delete(s.records, id)
	}
}

// revoke gives a launch up, also one that has not arrived yet, and returns what it has launched.
func (s *IdempotencyStore) revoke(kind idempotencyKind, scope, key string) (string, error) {
	id := idempotencyRecordID(kind, scope, key)
	launched := s.lookup(kind, scope, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[id]
	if rec == nil {
		now := time.Now()
		rec = &idempotencyRecord{Format: idempotencyFormat, Kind: kind, Scope: scope, Key: key, CreatedAt: now}
		s.records[id] = rec
	}
	rec.State, rec.ResultID, rec.UpdatedAt = idempotencyRevoked, firstNonEmpty(rec.ResultID, launched), time.Now()
	return rec.ResultID, s.persistLocked(id, rec)
}

func (s *IdempotencyStore) settleLocked(id string) {
	if settled := s.inflight[id]; settled != nil {
		close(settled)
		delete(s.inflight, id)
	}
}

func idempotencyScope(caller callerIdentity) string {
	if caller.Name == "" {
		return anonymousCaller
	}
	return "caller:" + caller.Name
}

func idempotencyKeyArg(args map[string]any) (string, error) {
	raw, present := args["idempotency_key"]
	if !present || raw == nil {
		return "", nil
	}
	key, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("idempotency_key must be a string")
	}
	if key == "" {
		return "", nil
	}
	if len(key) > idempotencyKeyMaxBytes {
		return "", fmt.Errorf("idempotency_key must be at most %d bytes", idempotencyKeyMaxBytes)
	}
	if strings.TrimSpace(key) != key {
		return "", fmt.Errorf("idempotency_key must not start or end with whitespace")
	}
	for _, r := range key {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("idempotency_key must not contain control characters")
		}
	}
	return key, nil
}

func runFingerprint(args map[string]any) string {
	session := getStringArg(args, "session_id", "")
	if session == "" {
		session = getStringArg(args, "resume", "")
	}
	maxCost, _ := maxCostArg(args)
	tools, _, _ := stringListArg(args, "tools")
	notify, target, _ := completionArgs(args)
	fields := map[string]any{
		"machine":              strings.TrimSpace(getStringArg(args, "machine", "")),
		"prompt":               getStringArg(args, "prompt", ""),
		"model":                strings.TrimSpace(getStringArg(args, "model", "")),
		"thinking":             strings.TrimSpace(getStringArg(args, "thinking", "")),
		"cwd":                  getStringArg(args, "cwd", ""),
		"yolo":                 getBoolArg(args, "yolo", false),
		"max_time":             strings.TrimSpace(getStringArg(args, "max_time", "")),
		"title":                getStringArg(args, "title", ""),
		"session_id":           strings.TrimSpace(session),
		"resume_job_id":        strings.TrimSpace(getStringArg(args, "resume_job_id", "")),
		"continue":             getBoolArg(args, "continue", false),
		"steerable":            getBoolArg(args, "steerable", false),
		"fallback":             strings.TrimSpace(getStringArg(args, "fallback", "")),
		"tools":                tools,
		"max_cost":             maxCost,
		"options":              args["options"],
		"notify_on_completion": notify,
		"completion_target":    effectiveCompletionTarget(notify, target, getStringArg(args, "parent_agent_id", "")),
	}
	// Added only when present, so keys recorded before sync existed keep matching.
	if options := args["sync"]; options != nil {
		fields["sync"] = canonicalSync(options)
	}
	return fingerprintFields(fields)
}

// canonicalSync writes equal sync options alike: without the defaults, and without what the plugin
// takes from the caller's session and omp for an agent, which may change between two tries. A thinking
// level the call itself names is its own field of the fingerprint.
func canonicalSync(raw any) any {
	options, ok := raw.(map[string]any)
	if !ok {
		return raw
	}
	out := maps.Clone(options)
	for key, standard := range map[string]any{"from": "working", "land": "auto", "allow_large": false, "agent": nil} {
		if value, set := out[key]; set && value == standard {
			delete(out, key)
		}
	}
	if agent, ok := out["agent"].(map[string]any); ok {
		agent = maps.Clone(agent)
		delete(agent, "model")
		delete(agent, "thinking")
		delete(agent, "omp_version")
		out["agent"] = agent
	}
	return out
}

func scheduleFingerprint(args map[string]any) string {
	prompt := getStringArg(args, "prompt", "")
	if prompt == "" {
		prompt = getStringArg(args, "text", "")
	}
	notify, target, _ := completionArgs(args)
	return fingerprintFields(map[string]any{
		"job_id":               getJobID(args),
		"prompt":               prompt,
		"model":                strings.TrimSpace(getStringArg(args, "model", "")),
		"thinking":             strings.TrimSpace(getStringArg(args, "thinking", "")),
		"cwd":                  getStringArg(args, "cwd", ""),
		"yolo":                 getBoolArg(args, "yolo", false),
		"max_time":             strings.TrimSpace(getStringArg(args, "max_time", "")),
		"title":                getStringArg(args, "title", ""),
		"steerable":            getBoolArg(args, "steerable", false),
		"resume":               getBoolArg(args, "resume", true),
		"fallback":             strings.TrimSpace(getStringArg(args, "fallback", "")),
		"notify_on_completion": notify,
		"completion_target":    effectiveCompletionTarget(notify, target, getStringArg(args, "parent_agent_id", "")),
	})
}

func fingerprintFields(fields map[string]any) string {
	data, err := json.Marshal(fields)
	if err != nil {
		data = []byte(fmt.Sprintf("%v", fields))
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (s *ScheduleStore) findByIdempotencyKey(scope, key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sch := range s.items {
		if sch.IdempotencyKey == key && sch.IdempotencyScope == scope {
			return sch.ID
		}
	}
	return ""
}

func (s *JobStore) findByIdempotencyKey(scope, key string) *Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, job := range s.jobs {
		job.mu.RLock()
		match := job.IdempotencyKey == key && job.IdempotencyScope == scope
		job.mu.RUnlock()
		if match {
			return job
		}
	}
	return nil
}
