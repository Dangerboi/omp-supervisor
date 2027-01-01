package main

import (
	"context"
	"fmt"
	"io"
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

// check, which may be nil, sees what the host has before anything leaves. deliver gets a nil bundle where the host
// lacks nothing.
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
		// git makes a bundle with the gap in it, and the host could not read its history. A gap behind what the host
		// has does no harm.
		commonDir, err := repoCommonDir(ctx, root)
		if err != nil {
			return err
		}
		local, err := localCommits(ctx, root, have)
		if err != nil {
			return err
		}
		if cut, err := shallowHistory(ctx, root, commonDir, commit, local); err != nil {
			return err
		} else if cut {
			return sendRefused{fmt.Errorf("%s: %w", root, errCutOff)}
		}
		bundle = func(w io.Writer) error { return writeBundle(ctx, root, refID, commit, have, w) }
	}
	return deliver(bundle)
}

// removeFromHost removes a job's checkout from its host. The managed copy of the repository stays
// while another job is about to get its checkout from it.
func (s *JobStore) removeFromHost(ctx context.Context, target *remoteMachine, own *Job, jobID string) error {
	gate := removalGate(target)
	gate.Lock()
	defer gate.Unlock()
	return hostSyncRemove(ctx, target, jobID, s.repoInTransfer(own))
}

func (s *JobStore) repoInTransfer(own *Job) bool {
	own.mu.RLock()
	key := own.Sync.RepoKey
	own.mu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, j := range s.jobs {
		j.mu.RLock()
		preparing := j != own && j.Status == "running" && j.phaseLocked() == syncPreparing && j.Sync.RepoKey == key
		j.mu.RUnlock()
		if preparing {
			return true
		}
	}
	return false
}
