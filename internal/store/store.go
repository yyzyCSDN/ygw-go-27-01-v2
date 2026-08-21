package store

import (
	"fmt"
	"sort"
	"sync"

	"example.com/pipelineflow/internal/model"
)

type Store struct {
	mu         sync.RWMutex
	topics     map[string]model.TopicConfig
	partitions map[string]model.Partition
	offsets    map[string]model.Offset
	replicas   map[string]model.ReplicaState
}

func New() *Store {
	return &Store{
		topics:     make(map[string]model.TopicConfig),
		partitions: make(map[string]model.Partition),
		offsets:    make(map[string]model.Offset),
		replicas:   make(map[string]model.ReplicaState),
	}
}

func (s *Store) PutTopic(topic model.TopicConfig) error {
	if topic.Name == "" || topic.Partitions <= 0 || topic.Replication <= 0 {
		return fmt.Errorf("invalid topic config")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics[topic.Name] = model.CloneConfig(topic)
	return nil
}

func (s *Store) GetTopic(name string) (model.TopicConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.topics[name]
	return model.CloneConfig(t), ok
}

func (s *Store) ListTopics() []model.TopicConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.TopicConfig, 0, len(s.topics))
	for _, t := range s.topics {
		out = append(out, model.CloneConfig(t))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Store) PutPartition(p model.Partition) error {
	if p.ID == "" || p.Topic == "" {
		return fmt.Errorf("invalid partition")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partitions[string(p.ID)] = model.ClonePartition(p)
	return nil
}

func (s *Store) GetPartition(id string) (model.Partition, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.partitions[id]
	return model.ClonePartition(p), ok
}

func (s *Store) PartitionsForTopic(topic string) []model.Partition {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Partition, 0)
	for _, p := range s.partitions {
		if string(p.Topic) == topic {
			out = append(out, model.ClonePartition(p))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

func (s *Store) PutOffset(offset model.Offset) error {
	if offset.Group == "" || offset.Partition == "" {
		return fmt.Errorf("invalid offset")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offsets[offset.Group+"|"+string(offset.Partition)] = offset
	return nil
}

func (s *Store) GetOffset(group, partition string) (model.Offset, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	o, ok := s.offsets[group+"|"+partition]
	return o, ok
}

func (s *Store) OffsetsForGroup(group string) []model.Offset {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Offset, 0)
	for _, o := range s.offsets {
		if o.Group == group {
			out = append(out, o)
		}
	}
	return out
}

func (s *Store) PutReplica(r model.ReplicaState) error {
	if r.Peer == "" {
		return fmt.Errorf("invalid replica state")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replicas[r.Peer] = r
	return nil
}

func (s *Store) GetReplica(peer string) (model.ReplicaState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.replicas[peer]
	return r, ok
}

func (s *Store) ListReplicas() []model.ReplicaState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.ReplicaState, 0, len(s.replicas))
	for _, r := range s.replicas {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Peer < out[j].Peer })
	return out
}
