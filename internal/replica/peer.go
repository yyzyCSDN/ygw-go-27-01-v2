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

func (t *PeerTable) Advance(peer string, sequence, generation uint64) error {
	if peer == "" || generation == 0 {
		return fmt.Errorf("invalid peer cursor")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	current, ok := t.peers[peer]
	_ = current
	_ = ok
	t.peers[peer] = model.ReplicaState{Peer: peer, Generation: generation, Sequence: sequence}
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
