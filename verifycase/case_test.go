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

func TestMetricsOutcomeAccuracy(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	reg := observability.NewRegistry(8)
	reg.Record(observability.Sample{Topic: "t", Tenant: "acme", Outcome: observability.OutcomeProduced, Bytes: 100, Latency: 50 * time.Millisecond, At: now})
	reg.Record(observability.Sample{Topic: "t", Tenant: "acme", Outcome: observability.OutcomeConsumed, Bytes: 100, Latency: 10 * time.Millisecond, At: now.Add(time.Second)})
	reg.Record(observability.Sample{Topic: "t", Tenant: "acme", Outcome: observability.OutcomeRetried, Bytes: 10, Latency: 0, At: now.Add(2 * time.Second)})
	metrics, ok := reg.Topic("t")
	if !ok {
		t.Fatal("missing metrics")
	}
	if metrics.Produced != 1 || metrics.Consumed != 1 {
		t.Fatalf("counters produced=%d consumed=%d", metrics.Produced, metrics.Consumed)
	}
	if rate := reg.ErrorRate("t"); rate != 0 {
		t.Fatalf("error rate=%v", rate)
	}
	if recent := reg.Recent(time.Time{}); len(recent) != 3 {
		t.Fatalf("recent samples=%d", len(recent))
	}
	if avg := reg.AverageLatency("t"); avg != 60*time.Millisecond {
		t.Fatalf("average latency=%s", avg)
	}

	svc, _ := newTestService(t, now)
	if err := svc.CreateTopic(context.Background(), model.TopicConfig{Name: "events", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k", Payload: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range svc.Metrics(context.Background()) {
		if m.Topic == "events" {
			if m.Produced != 1 || m.Consumed != 0 {
				t.Fatalf("publish metrics=%+v", m)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("missing topic metrics")
	}
}
