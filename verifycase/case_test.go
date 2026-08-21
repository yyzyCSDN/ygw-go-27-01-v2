package verifycase

import (
	"context"
	"fmt"
	"testing"
	"time"

	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/replica"
)

type recordingSink struct{ applied []uint64 }

func (s *recordingSink) Apply(_ context.Context, batch replica.Batch) error {
	for _, entry := range batch.Entries {
		s.applied = append(s.applied, entry.Sequence)
	}
	return nil
}

type failingSink struct{}

func (failingSink) Apply(context.Context, replica.Batch) error { return fmt.Errorf("apply failed") }

func TestReplicaGenerationGapRejected(t *testing.T) {
	now := time.Now()
	table := replica.NewPeerTable(func() time.Time { return now })
	sink := &recordingSink{}
	rep := replica.NewReplicator(table, sink)
	send := func(gen, from, to, seq uint64) error {
		return rep.Send(context.Background(), "peer", replica.Batch{
			Generation: gen,
			From:       from,
			To:         to,
			Entries:    []model.Event{{Sequence: seq, Topic: "t", Partition: "p", Key: "k", Payload: []byte("x"), ProducedAt: now}},
		})
	}
	if err := send(2, 1, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := send(2, 3, 3, 3); err == nil {
		t.Fatal("gap batch accepted")
	}
	if err := send(1, 4, 4, 4); err == nil {
		t.Fatal("older generation accepted")
	}
	state, _ := table.Get("peer")
	if state.Generation != 2 || state.Sequence != 1 {
		t.Fatalf("peer cursor=%+v", state)
	}
	if err := table.Advance("peer", 0, 2); err == nil {
		t.Fatal("sequence regression accepted")
	}
	if err := table.Advance("peer", 6, 1); err == nil {
		t.Fatal("generation regression accepted")
	}

	failTable := replica.NewPeerTable(func() time.Time { return now })
	failRep := replica.NewReplicator(failTable, failingSink{})
	if err := failRep.Send(context.Background(), "peer", replica.Batch{
		Generation: 1,
		From:       1,
		To:         1,
		Entries:    []model.Event{{Sequence: 1, Topic: "t", Partition: "p", Key: "k", Payload: []byte("x"), ProducedAt: now}},
	}); err == nil {
		t.Fatal("failing sink send succeeded")
	}
	if cur, ok := failTable.Get("peer"); ok && cur.Sequence != 0 {
		t.Fatalf("cursor advanced after failed apply: %+v", cur)
	}
}
