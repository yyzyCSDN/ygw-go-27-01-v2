package journal

import (
	"context"
	"fmt"
	"sync"
	"time"

	"example.com/pipelineflow/internal/model"
)

type Log struct {
	mu       sync.RWMutex
	next     uint64
	segments *SegmentBook
	events   map[uint64]model.Event
	wake     chan struct{}
}

func New() *Log {
	return &Log{
		segments: NewSegmentBook(),
		events:   make(map[uint64]model.Event),
		wake:     make(chan struct{}),
	}
}

func (l *Log) Append(event model.Event) (model.Event, error) {
	if event.Topic == "" || event.Partition == "" || event.Key == "" || len(event.Payload) == 0 || event.ProducedAt.IsZero() {
		return model.Event{}, fmt.Errorf("incomplete journal event")
	}
	l.mu.Lock()
	l.next++
	event.Sequence = l.next
	if err := l.segments.Append(event); err != nil {
		l.next--
		l.mu.Unlock()
		return model.Event{}, err
	}
	stored := model.CloneEvent(event)
	l.events[event.Sequence] = stored
	close(l.wake)
	l.wake = make(chan struct{})
	l.mu.Unlock()
	return stored, nil
}

func (l *Log) Read(after uint64, limit int) []model.Event {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]model.Event, 0)
	for seq := after + 1; seq <= l.next; seq++ {
		event, ok := l.events[seq]
		if !ok {
			continue
		}
		out = append(out, event)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out
}

func (l *Log) ReadPartition(partition string, after uint64, limit int) []model.Event {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]model.Event, 0)
	for seq := after + 1; seq <= l.next; seq++ {
		event, ok := l.events[seq]
		if !ok || string(event.Partition) != partition {
			continue
		}
		out = append(out, event)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out
}

func (l *Log) Wait(ctx context.Context, after uint64) ([]model.Event, error) {
	for {
		items := l.Read(after, 0)
		if len(items) > 0 || l.Size() > 0 {
			return items, nil
		}
		l.mu.RLock()
		wake := l.wake
		l.mu.RUnlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wake:
		}
	}
}

func (l *Log) Compact(before uint64) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Remove only events strictly below the boundary; the event at `before`
	// is retained so readers see a contiguous sequence across the compaction
	// point instead of a gap.
	for seq := uint64(1); seq < before; seq++ {
		delete(l.events, seq)
	}
	return l.segments.CompactBefore(before)
}

func (l *Log) Head() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.next
}

func (l *Log) Segments() []Segment {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments.Segments()
}

func (l *Log) Size() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.events)
}

var _ = time.Now
