package replica

import (
	"fmt"

	"example.com/pipelineflow/internal/model"
)

type Batch struct {
	Generation uint64
	From       uint64
	To         uint64
	Entries    []model.Event
}

func Validate(batch Batch) error {
	if batch.Generation == 0 || batch.From == 0 || batch.To < batch.From {
		return fmt.Errorf("invalid replication range")
	}
	if uint64(len(batch.Entries)) != batch.To-batch.From+1 {
		return fmt.Errorf("replication entry count mismatch")
	}
	for index, entry := range batch.Entries {
		expected := batch.From + uint64(index)
		if entry.Sequence != expected || entry.Key == "" || len(entry.Payload) == 0 {
			return fmt.Errorf("invalid replication entry at sequence %d", expected)
		}
	}
	return nil
}

func Clone(batch Batch) Batch {
	out := batch
	out.Entries = make([]model.Event, len(batch.Entries))
	for i, entry := range batch.Entries {
		out.Entries[i] = model.CloneEvent(entry)
	}
	return out
}

func HeadOf(batch Batch) uint64 {
	return batch.To
}
