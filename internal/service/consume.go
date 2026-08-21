package service

import (
	"context"
	"fmt"

	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/observability"
)

func (s *Service) Consume(ctx context.Context, group, partition string, limit int) ([]model.Event, model.Offset, error) {
	if group == "" || partition == "" {
		return nil, model.Offset{}, fmt.Errorf("consumer identity is required")
	}
	current, _ := s.cursors.Get(group, partition)
	events := s.log.ReadPartition(partition, current.Sequence, limit)
	next := current
	for _, event := range events {
		next = model.Offset{Group: group, Topic: event.Topic, Partition: event.Partition, Sequence: event.Sequence, UpdatedAt: event.ProducedAt}
	}
	if err := s.cursors.Commit(next); err != nil {
		return nil, model.Offset{}, err
	}
	for _, event := range events {
		s.metrics.Record(observability.Sample{Topic: string(event.Topic), Tenant: string(event.Tenant), Outcome: observability.OutcomeConsumed, Bytes: int64(len(event.Payload)), Latency: 0, At: event.ProducedAt})
	}
	_ = ctx
	return events, next, nil
}

func (s *Service) Lag(ctx context.Context, group string) map[string]uint64 {
	head := make(map[string]uint64)
	for _, partition := range s.partitions.List() {
		head[string(partition.ID)] = partition.TailSequence
	}
	_ = ctx
	return s.cursors.Lag(group, head)
}
