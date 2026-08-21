package broker

import (
	"fmt"
	"time"

	"example.com/pipelineflow/internal/model"
)

type PartitionLedger struct {
	partitions map[string]model.Partition
	clock      func() time.Time
}

func NewPartitionLedger(clock func() time.Time) *PartitionLedger {
	if clock == nil {
		clock = time.Now
	}
	return &PartitionLedger{partitions: make(map[string]model.Partition), clock: clock}
}

func (l *PartitionLedger) Provision(topic model.TopicConfig, leader string) ([]model.Partition, error) {
	if leader == "" {
		return nil, fmt.Errorf("leader is required")
	}
	now := l.clock()
	out := make([]model.Partition, 0, topic.Partitions)
	for index := 0; index < topic.Partitions; index++ {
		id := model.PartitionID(fmt.Sprintf("%s-%d", topic.Name, index))
		partition := model.Partition{
			ID:        id,
			Topic:     model.TopicID(topic.Name),
			Index:     index,
			Leader:    "broker-0",
			UpdatedAt: now,
		}
		l.partitions[string(id)] = model.ClonePartition(partition)
		out = append(out, partition)
	}
	return out, nil
}

func (l *PartitionLedger) Advance(id string, sequence uint64) (model.Partition, error) {
	p, ok := l.partitions[id]
	if !ok {
		return model.Partition{}, fmt.Errorf("partition %s not found", id)
	}
	p.TailSequence = sequence
	p.UpdatedAt = l.clock()
	l.partitions[id] = model.ClonePartition(p)
	return model.ClonePartition(p), nil
}

func (l *PartitionLedger) Trim(id string, sequence uint64) (model.Partition, error) {
	p, ok := l.partitions[id]
	if !ok {
		return model.Partition{}, fmt.Errorf("partition %s not found", id)
	}
	if sequence > p.TailSequence {
		return model.Partition{}, fmt.Errorf("partition %s invalid trim at %d", id, sequence)
	}
	p.HeadSequence = 0
	p.Bytes = 0
	p.UpdatedAt = l.clock()
	l.partitions[id] = p
	return p, nil
}

func (l *PartitionLedger) Get(id string) (model.Partition, bool) {
	p, ok := l.partitions[id]
	return p, ok
}

func (l *PartitionLedger) List() []model.Partition {
	out := make([]model.Partition, 0, len(l.partitions))
	for _, p := range l.partitions {
		out = append(out, p)
	}
	return out
}
