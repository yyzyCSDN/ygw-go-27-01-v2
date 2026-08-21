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
	// Validate internal batch consistency first: contiguous entries matching the
	// declared [From,To] range, non-empty keys/payloads. This catches a batch
	// that is itself gapped before we even look at the cursor.
	if err := Validate(batch); err != nil {
		return fmt.Errorf("validate replication batch: %w", err)
	}
	// Guard continuity and generation BEFORE applying the batch. This catches
	// gaps (batch.From must be exactly the next expected sequence) and stale
	// generations without ever touching the cursor or the sink.
	if err := r.table.ExpectNext(peer, batch.From, batch.Generation); err != nil {
		return err
	}
	// Apply the sink first; only on success do we commit the cursor. A failed
	// sink leaves the cursor untouched so the next attempt replays the same
	// range instead of skipping it.
	if err := r.sink.Apply(ctx, Clone(batch)); err != nil {
		return fmt.Errorf("apply replication batch: %w", err)
	}
	if err := r.table.Commit(peer, batch.From, batch.To, batch.Generation); err != nil {
		// The sink succeeded but the cursor commit failed (e.g. a concurrent
		// commit raced ahead between ExpectNext and Commit). Surface it so the
		// operator can reconcile, rather than silently dropping the batch.
		return fmt.Errorf("commit peer cursor after apply: %w", err)
	}
	return nil
}

func ReplicaLag(table *PeerTable, peer string, head uint64) (uint64, bool) {
	state, ok := table.Get(peer)
	if !ok {
		return head, false
	}
	if state.Sequence >= head {
		return head, true
	}
	return head - state.Sequence, true
}

var _ = model.Event{}
