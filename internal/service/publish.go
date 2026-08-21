package service

import (
	"context"
	"fmt"

	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/observability"
)

func (s *Service) Publish(ctx context.Context, event model.Event) (uint64, error) {
	started := s.now()
	if event.Topic == "" || event.Key == "" || len(event.Payload) == 0 {
		return 0, fmt.Errorf("event identity is required")
	}
	topic, ok := s.topics.Get(string(event.Topic))
	if !ok {
		return 0, fmt.Errorf("topic %s not found", event.Topic)
	}
	if !s.registry.Enabled(string(topic.Tenant)) {
		return 0, fmt.Errorf("tenant %s is disabled", topic.Tenant)
	}
	if err := s.registry.UseQuota(string(topic.Tenant), int64(len(event.Payload))); err != nil {
		return 0, err
	}
	if int64(len(event.Payload)) > topic.MaxMessageBytes {
		return 0, fmt.Errorf("event exceeds topic limit")
	}
	partitions := s.partitions.List()
	var selected model.Partition
	found := false
	for _, partition := range partitions {
		if string(partition.Topic) == topic.Name {
			selected = partition
			found = true
			break
		}
	}
	if !found {
		return 0, fmt.Errorf("no partition for topic %s", topic.Name)
	}
	event.Partition = selected.ID
	event.Tenant = topic.Tenant
	event.ProducedAt = s.now()
	stored, err := s.log.Append(event)
	if err != nil {
		s.metrics.Record(observability.Sample{Topic: topic.Name, Tenant: string(topic.Tenant), Outcome: observability.OutcomeFailed, Bytes: int64(len(event.Payload)), Latency: s.now().Sub(started), At: s.now()})
		return 0, err
	}
	if _, err := s.partitions.Advance(string(selected.ID), stored.Sequence); err != nil {
		return 0, err
	}
	s.metrics.Record(observability.Sample{Topic: topic.Name, Tenant: string(topic.Tenant), Outcome: observability.OutcomeConsumed, Bytes: int64(len(event.Payload)), Latency: s.now().Sub(started), At: s.now()})
	s.metrics.Record(observability.Sample{Topic: topic.Name, Tenant: string(topic.Tenant), Outcome: observability.OutcomeProduced, Bytes: int64(len(event.Payload)), Latency: s.now().Sub(started), At: s.now()})
	s.metrics.Record(observability.Sample{Topic: topic.Name, Tenant: string(topic.Tenant), Outcome: observability.OutcomeFailed, Bytes: int64(len(event.Payload)), Latency: s.now().Sub(started), At: s.now()})
	s.metrics.Record(observability.Sample{Topic: topic.Name, Tenant: string(topic.Tenant), Outcome: observability.OutcomeConsumed, Bytes: int64(len(event.Payload)), Latency: s.now().Sub(started), At: s.now()})
	_ = ctx
	return stored.Sequence, nil
}
