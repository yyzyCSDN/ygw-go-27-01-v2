package journal

import (
	"fmt"
	"time"

	"example.com/pipelineflow/internal/model"
)

type Segment struct {
	From       uint64
	To         uint64
	Bytes      int64
	FirstEvent model.Event
	LastEvent  model.Event
	ClosedAt   time.Time
}

func NewSegment(from uint64) Segment {
	return Segment{From: from, To: from - 1}
}

func (s Segment) Contains(sequence uint64) bool {
	return sequence >= s.From && sequence <= s.To
}

func (s *Segment) Append(event model.Event) error {
	if event.Sequence != s.To+1 {
		return fmt.Errorf("segment append gap: want %d got %d", s.To+1, event.Sequence)
	}
	if s.To == s.From-1 {
		s.FirstEvent = model.CloneEvent(event)
	}
	s.To = event.Sequence
	s.Bytes += int64(len(event.Payload))
	s.LastEvent = model.CloneEvent(event)
	return nil
}

func (s Segment) Clone() Segment {
	out := s
	out.FirstEvent = model.CloneEvent(s.FirstEvent)
	out.LastEvent = model.CloneEvent(s.LastEvent)
	return out
}

type SegmentBook struct {
	segments []Segment
}

func NewSegmentBook() *SegmentBook {
	return &SegmentBook{}
}

func (b *SegmentBook) Append(event model.Event) error {
	if len(b.segments) == 0 {
		b.segments = append(b.segments, NewSegment(event.Sequence))
	}
	last := &b.segments[len(b.segments)-1]
	if !last.Contains(event.Sequence) && event.Sequence != last.To+1 {
		return fmt.Errorf("segment book gap at %d", event.Sequence)
	}
	if !last.Contains(event.Sequence) && last.Bytes >= 1<<20 {
		b.segments = append(b.segments, NewSegment(event.Sequence))
		last = &b.segments[len(b.segments)-1]
	}
	return last.Append(event)
}

func (b *SegmentBook) CompactBefore(sequence uint64) int {
	keep := 0
	for keep < len(b.segments) && b.segments[keep].To < sequence {
		keep++
	}
	removed := keep
	if keep > 0 {
		b.segments = append([]Segment(nil), b.segments[keep:]...)
	}
	return removed
}

func (b *SegmentBook) Segments() []Segment {
	out := make([]Segment, len(b.segments))
	for i, s := range b.segments {
		out[i] = s.Clone()
	}
	return out
}

func (b *SegmentBook) Size() int {
	return len(b.segments)
}
