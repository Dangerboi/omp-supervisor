package main

import (
	"context"
	"io"
	"strings"
	"sync"
)

// removalGates keeps a removal on one host apart from the start of a transfer to it: the host's
// answer to what it has decides what is sent, and a removal beside it could take that away.
var removalGates sync.Map

func removalGate(target *remoteMachine) *sync.RWMutex {
	gate, _ := removalGates.LoadOrStore(target.SSHHost+"\x00"+target.Command, &sync.RWMutex{})
	return gate.(*sync.RWMutex)
}

// sendRefused is a commit its check does not let leave. Trying again would find the same.
type sendRefused struct{ error }

func (r sendRefused) Unwrap() error { return r.error }

// sendCommit asks a host what it has of the repository and gives deliver a bundle of what it lacks
// of commit, nil where it lacks nothing. refID names the hub's base ref, which holds commit. check,
// which may be nil, sees what the host has before anything leaves.
func sendCommit(ctx context.Context, target *remoteMachine, root, repoKey, refID, commit string, check func(have []string) error, deliver func(bundle func(io.Writer) error) error) error {
	gate := removalGate(target)
	gate.RLock()
	have, err := hostHave(ctx, target, repoKey)
	gate.RUnlock()
	if err != nil {
		return err
	}
	if check != nil {
		if err := check(have); err != nil {
			return sendRefused{err}
		}
	}
	needed, err := bundleNeeded(ctx, root, commit, have)
	if err != nil {
		return err
	}
	var bundle func(io.Writer) error
	if needed {
		bundle = func(w io.Writer) error { return writeBundle(ctx, root, refID, commit, have, w) }
	}
	return deliver(bundle)
}

// removeFromHost removes a job's checkout from its host. The managed copy of the repository stays
// while another job is about to get its checkout from it.
func (s *JobStore) removeFromHost(ctx context.Context, target *remoteMachine, jobID string) error {
	gate := removalGate(target)
	gate.Lock()
	defer gate.Unlock()
	return hostSyncRemove(ctx, target, jobID, s.repoInTransfer(jobID))
}

// repoInTransfer reports another job that is still preparing from the repository of jobID.
func (s *JobStore) repoInTransfer(jobID string) bool {
	// The checkout of a landing's check is named after its job, which has no record under that name.
	owner := strings.TrimPrefix(jobID, landCheckStem)
	own := s.get(owner)
	if own == nil || own.Sync == nil {
		return false
	}
	own.mu.RLock()
	key := own.Sync.RepoKey
	own.mu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id, j := range s.jobs {
		j.mu.RLock()
		preparing := id != owner && j.Status == "running" && j.phaseLocked() == syncPreparing && j.Sync.RepoKey == key
		j.mu.RUnlock()
		if preparing {
			return true
		}
	}
	return false
}
