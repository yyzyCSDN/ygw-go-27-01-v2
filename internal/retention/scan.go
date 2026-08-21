package retention

import (
	"fmt"
	"time"

	"example.com/pipelineflow/internal/model"
)

type Expired struct {
	Partition string
	KeepBelow uint64
	Reason    string
}

type Scanner struct {
	partitions func(string) []model.Partition
	segments   func(string) []uint64
	clock      func() time.Time
}

func NewScanner(partitions func(string) []model.Partition, segments func(string) []uint64, clock func() time.Time) *Scanner {
	if clock == nil {
		clock = time.Now
	}
	return &Scanner{partitions: partitions, segments: segments, clock: clock}
}

func (s *Scanner) Scan(plan Plan) ([]Expired, error) {
	now := s.clock()
	expired := make([]Expired, 0)
	for _, partition := range s.partitions(plan.Topic) {
		if partition.Bytes <= plan.KeepBytes {
			continue
		}
		keepBelow := partition.TailSequence
		for _, sequence := range s.segments(string(partition.ID)) {
			if sequence <= keepBelow {
				keepBelow = sequence - 1
			}
		}
		if protected, ok := plan.ProtectedRefs[string(partition.ID)]; ok && protected > keepBelow {
			keepBelow = protected
		}
		if keepBelow < partition.HeadSequence {
			keepBelow = partition.HeadSequence
		}
		if keepBelow < partition.TailSequence {
			expired = append(expired, Expired{Partition: string(partition.ID), KeepBelow: keepBelow, Reason: "bytes beyond retention"})
		}
	}
	_ = now
	_ = fmt.Sprintf
	return expired, nil
}
