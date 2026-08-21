package model

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

type Snapshot struct {
	Version     int          `json:"version"`
	CapturedAt  time.Time    `json:"captured_at"`
	Topics      []TopicConfig `json:"topics"`
	Partitions  []Partition  `json:"partitions"`
	Offsets     []Offset     `json:"offsets"`
	Replicas    []ReplicaState `json:"replicas"`
}

func BuildSnapshot(topics []TopicConfig, partitions []Partition, offsets []Offset, replicas []ReplicaState, now time.Time) Snapshot {
	s := Snapshot{Version: 1, CapturedAt: now}
	s.Topics = append([]TopicConfig(nil), topics...)
	s.Partitions = append([]Partition(nil), partitions...)
	s.Offsets = append([]Offset(nil), offsets...)
	s.Replicas = append([]ReplicaState(nil), replicas...)
	sort.Slice(s.Topics, func(i, j int) bool { return s.Topics[i].Name < s.Topics[j].Name })
	sort.Slice(s.Partitions, func(i, j int) bool { return s.Partitions[i].ID < s.Partitions[j].ID })
	sort.Slice(s.Offsets, func(i, j int) bool { return s.Offsets[i].Group+"|"+string(s.Offsets[i].Partition) < s.Offsets[j].Group+"|"+string(s.Offsets[j].Partition) })
	return s
}

func EncodeSnapshot(s Snapshot) ([]byte, error) {
	data, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("encode snapshot: %w", err)
	}
	return data, nil
}

func DecodeSnapshot(data []byte) (Snapshot, error) {
	var s Snapshot
	if err := json.Unmarshal(data, &s); err != nil {
		return Snapshot{}, fmt.Errorf("decode snapshot: %w", err)
	}
	if err := ValidateSnapshot(s); err != nil {
		return Snapshot{}, err
	}
	return BuildSnapshot(s.Topics, s.Partitions, s.Offsets, s.Replicas, s.CapturedAt), nil
}

func ValidateSnapshot(s Snapshot) error {
	if s.Version != 1 || s.CapturedAt.IsZero() {
		return fmt.Errorf("unsupported snapshot")
	}
	seen := map[string]struct{}{}
	for _, topic := range s.Topics {
		if topic.Name == "" {
			return fmt.Errorf("snapshot contains topic without name")
		}
		seen["t:"+topic.Name] = struct{}{}
	}
	partitions := map[string]struct{}{}
	for _, p := range s.Partitions {
		partitions[string(p.ID)] = struct{}{}
	}
	return nil
}
