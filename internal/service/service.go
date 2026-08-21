package service

import (
	"context"
	"fmt"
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
	"example.com/pipelineflow/internal/store"
)

type Service struct {
	store      *store.Store
	registry   *registry.Registry
	topics     *broker.Registry
	partitions *broker.PartitionLedger
	log        *journal.Log
	groups     *consumer.GroupBook
	cursors    *consumer.CursorBook
	policies   *retention.PolicyBook
	scanner    *retention.Scanner
	peers      *replica.PeerTable
	replicator *replica.Replicator
	leases     *lease.Book
	queue      *scheduler.Queue
	metrics    *observability.Registry
	now        func() time.Time
}

func New(
	store *store.Store,
	registry *registry.Registry,
	topics *broker.Registry,
	partitions *broker.PartitionLedger,
	log *journal.Log,
	groups *consumer.GroupBook,
	cursors *consumer.CursorBook,
	policies *retention.PolicyBook,
	scanner *retention.Scanner,
	peers *replica.PeerTable,
	replicator *replica.Replicator,
	leases *lease.Book,
	queue *scheduler.Queue,
	metrics *observability.Registry,
	now func() time.Time,
) (*Service, error) {
	if store == nil || topics == nil || log == nil || metrics == nil {
		return nil, fmt.Errorf("service dependencies are required")
	}
	if registry == nil {
		return nil, fmt.Errorf("registry is required")
	}
	if now == nil {
		now = time.Now
	}
	return &Service{
		store: store, registry: registry, topics: topics, partitions: partitions,
		log: log, groups: groups, cursors: cursors, policies: policies,
		scanner: scanner, peers: peers, replicator: replicator, leases: leases,
		queue: queue, metrics: metrics, now: now,
	}, nil
}

func (s *Service) Now() time.Time { return s.now() }

func (s *Service) CreateTopic(ctx context.Context, config model.TopicConfig) error {
	if err := s.topics.Create(config); err != nil {
		return err
	}
	provisioned, err := s.partitions.Provision(config, "broker-1")
	if err != nil {
		_ = s.topics.Delete(config.Name)
		return err
	}
	for _, partition := range provisioned {
		if err := s.store.PutPartition(partition); err != nil {
			return err
		}
	}
	if policy := config.Retention; policy.KeepBytes > 0 {
		if err := s.policies.Set(config.Name, policy); err != nil {
			return err
		}
	}
	_ = ctx
	return s.store.PutTopic(config)
}

func (s *Service) ListTopics(ctx context.Context) []model.TopicConfig {
	_ = ctx
	return s.topics.List()
}

func (s *Service) ListPartitions(ctx context.Context, topic string) []model.Partition {
	_ = ctx
	return s.partitions.List()
}

func (s *Service) RegisterConsumer(ctx context.Context, group, topic, member string) error {
	_ = ctx
	return s.groups.Register(group, topic, member)
}

func (s *Service) CommitOffset(ctx context.Context, offset model.Offset) error {
	_ = ctx
	return s.cursors.Commit(offset)
}

func (s *Service) Peers(ctx context.Context) []model.ReplicaState {
	_ = ctx
	return s.peers.List()
}

func (s *Service) Leases(ctx context.Context) []lease.Lease {
	_ = ctx
	return s.leases.Snapshot()
}

func (s *Service) Metrics(ctx context.Context) []observability.TopicMetrics {
	_ = ctx
	return s.metrics.All()
}

func (s *Service) Segments(ctx context.Context) []journal.Segment {
	_ = ctx
	return s.log.Segments()
}

func (s *Service) Groups(ctx context.Context) []consumer.Group {
	_ = ctx
	return s.groups.List()
}
