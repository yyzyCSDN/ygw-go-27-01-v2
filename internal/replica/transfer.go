package replica

import (
	"context"
	"fmt"

	"example.com/pipelineflow/internal/model"
)

type Sink interface {
	Apply(context.Context, Batch) error
}

type SinkFunc func(context.Context, Batch) error

func (f SinkFunc) Apply(ctx context.Context, batch Batch) error { return f(ctx, batch) }

type Replicator struct {
	table *PeerTable
	sink  Sink
}

func NewReplicator(table *PeerTable, sink Sink) *Replicator {
	return &Replicator{table: table, sink: sink}
}

func (r *Replicator) Send(ctx context.Context, peer string, batch Batch) error {
	if peer == "" {
		return fmt.Errorf("peer is required")
	}
	if err := Validate(batch); err != nil {
		return err
	}
	current, ok := r.table.Get(peer)
	if ok && current.Generation == batch.Generation && current.Sequence+1 != batch.From {
		return fmt.Errorf("replication gap for %s: cursor=%d from=%d", peer, current.Sequence, batch.From)
	}
	if err := r.sink.Apply(ctx, Clone(batch)); err != nil {
		return fmt.Errorf("apply replication batch: %w", err)
	}
	return r.table.Advance(peer, batch.To, batch.Generation)
}

func ReplicaLag(table *PeerTable, peer string, head uint64) (uint64, bool) {
	state, ok := table.Get(peer)
	if !ok {
		return head, false
	}
	if state.Sequence >= head {
		return 0, true
	}
	return head - state.Sequence, true
}

var _ = model.Event{}
