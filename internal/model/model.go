package model

import "time"

type TopicID string
type TenantID string
type PartitionID string

type Retention struct {
	KeepBytes      int64
	KeepDuration   time.Duration
	MinPartitions  int
}

type TopicConfig struct {
	Name          string
	Tenant        TenantID
	Tags          []string
	Partitions    int
	Replication   int
	Retention     Retention
	CreatedAt     time.Time
	UpdatedAt     time.Time
	MaxMessageBytes int64
}

type Partition struct {
	ID           PartitionID
	Topic        TopicID
	Index        int
	Leader       string
	Replicas     []string
	HeadSequence uint64
	TailSequence uint64
	Bytes        int64
	UpdatedAt    time.Time
}

type Event struct {
	Sequence  uint64
	Topic     TopicID
	Partition PartitionID
	Tenant    TenantID
	Key       string
	Payload   []byte
	ProducedAt time.Time
}

type Offset struct {
	Group   string
	Topic   TopicID
	Partition PartitionID
	Sequence uint64
	UpdatedAt time.Time
}

type ReplicaState struct {
	Peer       string
	Generation uint64
	Sequence   uint64
	UpdatedAt  time.Time
}

func CloneEvent(event Event) Event {
	out := event
	out.Payload = append([]byte(nil), event.Payload...)
	return out
}

func ClonePartition(p Partition) Partition {
	out := p
	out.Replicas = append([]string(nil), p.Replicas...)
	return out
}

func CloneConfig(c TopicConfig) TopicConfig {
	out := c
	out.Tags = append([]string(nil), c.Tags...)
	return out
}
