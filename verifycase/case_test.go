package verifycase

import (
	"bytes"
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

func TestTenantQuotaGate(t *testing.T) {
	now := time.Now()
	svc, tenants := newTestService(t, now)
	if err := svc.CreateTopic(context.Background(), model.TopicConfig{Name: "events", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1 << 21}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k", Payload: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte("b"), 1<<20)
	if _, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "big", Payload: big}); err == nil {
		t.Fatal("quota-exceeded publish accepted")
	}
	if err := tenants.Set(registry.TenantState{ID: "acme", Enabled: false, Quota: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k2", Payload: []byte("x")}); err == nil {
		t.Fatal("disabled tenant publish accepted")
	}
}
