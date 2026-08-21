package service_test

import (
	"context"
	"strings"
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

func newTestService(t *testing.T, tenant registry.TenantState) (*service.Service, *journal.Log, *registry.Registry) {
	t.Helper()
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }
	st := store.New()
	tenants := registry.New()
	if err := tenants.Set(tenant); err != nil {
		t.Fatalf("set tenant: %v", err)
	}
	topics := broker.NewRegistry(clock)
	partitions := broker.NewPartitionLedger(clock)
	logStore := journal.New()
	groups := consumer.NewGroupBook(clock)
	cursors := consumer.NewCursorBook()
	policies := retention.NewPolicyBook()
	scanner := retention.NewScanner(
		func(string) []model.Partition { return nil },
		func(string) []uint64 { return nil },
		clock,
	)
	peers := replica.NewPeerTable(clock)
	replicator := replica.NewReplicator(peers, replica.SinkFunc(func(context.Context, replica.Batch) error { return nil }))
	leases := lease.NewBook(clock)
	queue := scheduler.NewQueue()
	metrics := observability.NewRegistry(256)
	svc, err := service.New(st, tenants, topics, partitions, logStore, groups, cursors, policies, scanner, peers, replicator, leases, queue, metrics, clock)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return svc, logStore, tenants
}

func mustCreateTopic(t *testing.T, svc *service.Service) {
	t.Helper()
	if err := svc.CreateTopic(context.Background(), model.TopicConfig{
		Name: "events", Tenant: "demo", Partitions: 3, Replication: 2,
		MaxMessageBytes: 1 << 20,
		Retention:       model.Retention{KeepBytes: 1 << 30, KeepDuration: 7 * 24 * time.Hour},
	}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
}

// A disabled tenant must not be able to publish: the event is rejected before
// it reaches the journal, so nothing is persisted.
func TestPublish_DisabledTenantRejected(t *testing.T) {
	svc, logStore, _ := newTestService(t, registry.TenantState{ID: "demo", Enabled: false, Quota: 1 << 40})
	mustCreateTopic(t, svc)

	before := logStore.Head()
	_, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k1", Payload: []byte("hello")})
	if err == nil {
		t.Fatal("expected publish to be rejected for disabled tenant")
	}
	if !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("expected disabled error, got %v", err)
	}
	if got := logStore.Head(); got != before {
		t.Fatalf("disabled tenant event was persisted: head %d -> %d", before, got)
	}
}

// When the tenant quota is exhausted, the publish is rejected and the event
// must not be persisted.
func TestPublish_QuotaExceededRejected(t *testing.T) {
	svc, logStore, _ := newTestService(t, registry.TenantState{ID: "demo", Enabled: true, Quota: 10})
	mustCreateTopic(t, svc)

	// First publish fits within quota and is persisted.
	if _, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k1", Payload: []byte("123456")}); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	before := logStore.Head()

	// Second publish overruns the remaining quota and must be rejected without persisting.
	_, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k2", Payload: []byte("123456")})
	if err == nil {
		t.Fatal("expected publish to be rejected when quota exhausted")
	}
	if !strings.Contains(err.Error(), "quota") {
		t.Fatalf("expected quota error, got %v", err)
	}
	if got := logStore.Head(); got != before {
		t.Fatalf("over-quota event was persisted: head %d -> %d", before, got)
	}
}

// An enabled tenant with remaining quota publishes normally.
func TestPublish_EnabledTenantSucceeds(t *testing.T) {
	svc, logStore, _ := newTestService(t, registry.TenantState{ID: "demo", Enabled: true, Quota: 1 << 40})
	mustCreateTopic(t, svc)

	seq, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k1", Payload: []byte("hello")})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if seq != 1 {
		t.Fatalf("expected sequence 1, got %d", seq)
	}
	if got := logStore.Head(); got != 1 {
		t.Fatalf("expected journal head 1, got %d", got)
	}
}
