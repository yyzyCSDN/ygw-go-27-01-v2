package verifycase

import (
	"context"
	"testing"
	"time"

	"example.com/pipelineflow/internal/broker"
	"example.com/pipelineflow/internal/consumer"
	"example.com/pipelineflow/internal/journal"
	"example.com/pipelineflow/internal/lease"
	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/observability"
	"example.com/pipelineflow/internal/registry"
	"example.com/pipelineflow/internal/replica"
	"example.com/pipelineflow/internal/retention"
	"example.com/pipelineflow/internal/scheduler"
	"example.com/pipelineflow/internal/service"
	"example.com/pipelineflow/internal/store"
)

func newTestService(t *testing.T, now time.Time) (*service.Service, *registry.Registry) {
	t.Helper()
	nowFn := func() time.Time { return now }
	st := store.New()
	tenants := registry.New()
	if err := tenants.Set(registry.TenantState{ID: "acme", Enabled: true, Quota: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	topics := broker.NewRegistry(nowFn)
	partitions := broker.NewPartitionLedger(nowFn)
	logStore := journal.New()
	groups := consumer.NewGroupBook(nowFn)
	cursors := consumer.NewCursorBook()
	policies := retention.NewPolicyBook()
	scanner := retention.NewScanner(
		func(topic string) []model.Partition { return nil },
		func(partition string) []uint64 { return nil },
		nowFn,
	)
	peers := replica.NewPeerTable(nowFn)
	replicator := replica.NewReplicator(peers, replica.SinkFunc(func(context.Context, replica.Batch) error { return nil }))
	leases := lease.NewBook(nowFn)
	queue := scheduler.NewQueue()
	metrics := observability.NewRegistry(16)
	svc, err := service.New(st, tenants, topics, partitions, logStore, groups, cursors, policies, scanner, peers, replicator, leases, queue, metrics, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	return svc, tenants
}

func TestSnapshotOrphanValidation(t *testing.T) {
	now := time.Now()
	orphan := model.Snapshot{
		Version:    1,
		CapturedAt: now,
		Topics:     []model.TopicConfig{{Name: "t", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024}},
		Partitions: []model.Partition{{ID: "p1", Topic: model.TopicID("ghost"), Index: 0, TailSequence: 1}},
	}
	if err := model.ValidateSnapshot(orphan); err == nil {
		t.Fatal("orphan partition accepted")
	}
	if _, err := model.EncodeSnapshot(orphan); err == nil {
		t.Fatal("orphan snapshot encoded")
	}

	duplicate := model.Snapshot{
		Version:    1,
		CapturedAt: now,
		Topics:     []model.TopicConfig{{Name: "t", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024}},
		Partitions: []model.Partition{
			{ID: "p1", Topic: model.TopicID("t"), Index: 0, TailSequence: 1},
			{ID: "p1", Topic: model.TopicID("t"), Index: 1, TailSequence: 2},
		},
	}
	if err := model.ValidateSnapshot(duplicate); err == nil {
		t.Fatal("duplicate partition accepted")
	}

	offsetOrphan := model.Snapshot{
		Version:    1,
		CapturedAt: now,
		Topics:     []model.TopicConfig{{Name: "t", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024}},
		Partitions: []model.Partition{{ID: "p1", Topic: model.TopicID("t"), Index: 0, TailSequence: 1}},
		Offsets:    []model.Offset{{Group: "g", Partition: "nope", Sequence: 1}},
	}
	if err := model.ValidateSnapshot(offsetOrphan); err == nil {
		t.Fatal("orphan offset accepted")
	}

	dupTopics := model.Snapshot{
		Version:    1,
		CapturedAt: now,
		Topics: []model.TopicConfig{
			{Name: "t", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024},
			{Name: "t", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024},
		},
	}
	data, err := model.EncodeSnapshot(dupTopics)
	if err == nil {
		svc, _ := newTestService(t, now)
		if _, recoverErr := svc.Recover(context.Background(), data); recoverErr == nil {
			t.Fatal("recover accepted duplicate topics")
		}
	}
}
