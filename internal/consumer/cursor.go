package consumer

import (
	"fmt"
	"sync"

	"example.com/pipelineflow/internal/model"
)

type CursorBook struct {
	mu      sync.Mutex
	offsets map[string]model.Offset
}

func NewCursorBook() *CursorBook {
	return &CursorBook{offsets: make(map[string]model.Offset)}
}

func (b *CursorBook) key(group, partition string) string {
	return group + "|" + partition
}

func (b *CursorBook) Commit(offset model.Offset) error {
	if offset.Group == "" || offset.Partition == "" {
		return fmt.Errorf("invalid offset commit")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	current, ok := b.offsets[b.key(offset.Group, string(offset.Partition))]
	if ok && offset.Sequence < current.Sequence {
		return fmt.Errorf("offset regression for %s on %s", offset.Group, offset.Partition)
	}
	b.offsets[b.key(offset.Group, string(offset.Partition))] = offset
	return nil
}

func (b *CursorBook) Get(group, partition string) (model.Offset, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	offset, ok := b.offsets[b.key(group, partition)]
	return offset, ok
}

func (b *CursorBook) All() []model.Offset {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]model.Offset, 0, len(b.offsets))
	for _, offset := range b.offsets {
		out = append(out, offset)
	}
	return out
}

func (b *CursorBook) Lag(group string, head map[string]uint64) map[string]uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]uint64)
	for partition, h := range head {
		offset, ok := b.offsets[b.key(group, partition)]
		if !ok {
			out[partition] = h
			continue
		}
		if offset.Sequence >= h {
			out[partition] = 0
			continue
		}
		out[partition] = h - offset.Sequence
	}
	return out
}
