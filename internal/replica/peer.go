package replica

import (
	"fmt"
	"sync"
	"time"

	"example.com/pipelineflow/internal/model"
)

type PeerTable struct {
	mu    sync.RWMutex
	peers map[string]model.ReplicaState
	clock func() time.Time
}

func NewPeerTable(clock func() time.Time) *PeerTable {
	if clock == nil {
		clock = time.Now
	}
	return &PeerTable{peers: make(map[string]model.ReplicaState), clock: clock}
}

// Advance restores a peer's cursor to an absolute (sequence, generation)
// state. It is the recovery path: it does not enforce batch continuity (there
// is no batch "From" to check against), but it still refuses to move a known
// peer backward in generation or sequence so a stale snapshot cannot regress a
// live cursor. Replication traffic must use ExpectNext + Commit instead.
func (t *PeerTable) Advance(peer string, sequence, generation uint64) error {
	if peer == "" || generation == 0 || sequence == 0 {
		return fmt.Errorf("invalid peer cursor")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if current, ok := t.peers[peer]; ok {
		if generation < current.Generation {
			return fmt.Errorf("peer %s generation regression: have %d, got %d", peer, current.Generation, generation)
		}
		if generation == current.Generation && sequence < current.Sequence {
			return fmt.Errorf("peer %s sequence regression: have %d, got %d", peer, current.Sequence, sequence)
		}
	}
	t.peers[peer] = model.ReplicaState{Peer: peer, Generation: generation, Sequence: sequence, UpdatedAt: t.clock()}
	return nil
}

// ExpectNext verifies that a batch starting at from in generation would be a
// legal continuation of the peer's cursor, without mutating anything. Send
// calls this BEFORE applying the sink so a gapped or stale-generation batch is
// rejected before any data is written. A newer generation resets the cursor
// (its first batch need not be contiguous with the prior generation);
// continuity is enforced within the same generation.
func (t *PeerTable) ExpectNext(peer string, from, generation uint64) error {
	if peer == "" || generation == 0 || from == 0 {
		return fmt.Errorf("invalid peer expectation")
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	current, ok := t.peers[peer]
	if !ok {
		// First batch for this peer establishes the baseline cursor.
		return nil
	}
	if generation < current.Generation {
		return fmt.Errorf("peer %s generation regression: have %d, got %d", peer, current.Generation, generation)
	}
	if generation == current.Generation && from != current.Sequence+1 {
		return fmt.Errorf("peer %s continuity gap: expected from %d, got %d", peer, current.Sequence+1, from)
	}
	return nil
}

// Commit advances the peer cursor to to only when from is exactly the next
// expected sequence for generation, atomically under the write lock. Send
// calls this AFTER a successful sink apply, so the cursor moves only once the
// batch has truly been applied. The re-validation guards against a concurrent
// commit racing between ExpectNext and Commit.
func (t *PeerTable) Commit(peer string, from, to, generation uint64) error {
	if peer == "" || generation == 0 || from == 0 || to < from {
		return fmt.Errorf("invalid peer commit")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	current, ok := t.peers[peer]
	if ok {
		if generation < current.Generation {
			return fmt.Errorf("peer %s generation regression: have %d, got %d", peer, current.Generation, generation)
		}
		if generation == current.Generation {
			if from != current.Sequence+1 {
				return fmt.Errorf("peer %s continuity gap: expected from %d, got %d", peer, current.Sequence+1, from)
			}
			if to <= current.Sequence {
				return fmt.Errorf("peer %s sequence regression: have %d, got %d", peer, current.Sequence, to)
			}
		}
	}
	t.peers[peer] = model.ReplicaState{Peer: peer, Generation: generation, Sequence: to, UpdatedAt: t.clock()}
	return nil
}

func (t *PeerTable) Get(peer string) (model.ReplicaState, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	state, ok := t.peers[peer]
	return state, ok
}

func (t *PeerTable) List() []model.ReplicaState {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]model.ReplicaState, 0, len(t.peers))
	for _, state := range t.peers {
		out = append(out, state)
	}
	return out
}
