package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"example.com/pipelineflow/internal/broker"
	"example.com/pipelineflow/internal/consumer"
	"example.com/pipelineflow/internal/controlplane"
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

func main() {
	now := time.Now
	st := store.New()
	tenants := registry.New()
	_ = tenants.Set(registry.TenantState{ID: "demo", Enabled: true, Quota: 1 << 40})
	topics := broker.NewRegistry(now)
	partitions := broker.NewPartitionLedger(now)
	logStore := journal.New()
	groups := consumer.NewGroupBook(now)
	cursors := consumer.NewCursorBook()
	policies := retention.NewPolicyBook()
	scanner := retention.NewScanner(
		func(topic string) []model.Partition {
			out := make([]model.Partition, 0)
			for _, p := range partitions.List() {
				if string(p.Topic) == topic {
					out = append(out, p)
				}
			}
			return out
		},
		func(partition string) []uint64 {
			seqs := make([]uint64, 0)
			for _, segment := range logStore.Segments() {
				if string(segment.LastEvent.Partition) == partition {
					seqs = append(seqs, segment.To)
				}
			}
			return seqs
		},
		now,
	)
	peers := replica.NewPeerTable(now)
	applied := make(map[string]uint64)
	replicator := replica.NewReplicator(peers, replica.SinkFunc(func(_ context.Context, batch replica.Batch) error {
		for _, entry := range batch.Entries {
			applied[string(entry.Partition)] = entry.Sequence
		}
		return nil
	}))
	leases := lease.NewBook(now)
	queue := scheduler.NewQueue()
	metrics := observability.NewRegistry(256)
	svc, err := service.New(st, tenants, topics, partitions, logStore, groups, cursors, policies, scanner, peers, replicator, leases, queue, metrics, now)
	if err != nil {
		log.Fatal(err)
	}
	_ = svc.CreateTopic(context.Background(), model.TopicConfig{
		Name: "events", Tenant: "demo", Partitions: 3, Replication: 2,
		MaxMessageBytes: 1 << 20,
		Retention:       model.Retention{KeepBytes: 1 << 30, KeepDuration: 7 * 24 * time.Hour},
	})
	_, _ = svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k1", Payload: []byte("hello")})
	_, _ = svc.Publish(context.Background(), model.Event{Topic: "events", Key: "k2", Payload: []byte("world")})

	server, err := controlplane.New(svc, now)
	if err != nil {
		log.Fatal(err)
	}
	address := os.Getenv("PIPELINEFLOW_ADDR")
	if address == "" {
		address = "127.0.0.1:8080"
	}
	log.Printf("pipelineflow listening on %s", address)
	if err := http.ListenAndServe(address, server.Handler()); err != nil {
		log.Fatal(err)
	}
}
