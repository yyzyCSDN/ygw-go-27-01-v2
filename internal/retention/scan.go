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
		// Active consumers still reference this partition; cleaning it up
		// would mutate state mid-consume and break the reader, so skip it.
		if _, referenced := plan.ProtectedRefs[string(partition.ID)]; referenced {
			continue
		}
		keepBelow := partition.TailSequence
		if partition.Bytes > 0 {
			expired = append(expired, Expired{Partition: string(partition.ID), KeepBelow: keepBelow, Reason: "bytes beyond retention"})
		}
	}
	_ = now
	_ = fmt.Sprintf
	return expired, nil
}
