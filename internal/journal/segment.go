package journal

import (
	"fmt"
	"time"

	"example.com/pipelineflow/internal/model"
)

// DefaultMaxSegmentBytes is the byte threshold at which a segment rolls over
// into a fresh segment. A segment is rolled once its accumulated payload bytes
// reach this size; events are never appended to a segment that has already
// crossed the threshold.
const DefaultMaxSegmentBytes int64 = 1 << 20 // 1 MiB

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
	s.To = event.Sequence
	s.Bytes += int64(len(event.Payload))
	return nil
}

func (s Segment) Clone() Segment {
	return s
}

type SegmentBook struct {
	segments        []Segment
	maxSegmentBytes int64
}

func NewSegmentBook() *SegmentBook {
	return &SegmentBook{maxSegmentBytes: DefaultMaxSegmentBytes}
}

// WithMaxSegmentBytes overrides the byte threshold at which segments roll over.
// Must be positive; otherwise the default is retained.
func (b *SegmentBook) WithMaxSegmentBytes(n int64) *SegmentBook {
	if n > 0 {
		b.maxSegmentBytes = n
	}
	return b
}

func (b *SegmentBook) Append(event model.Event) error {
	// Roll a fresh segment whenever the current one has already reached the
	// threshold. Events are never appended to a segment that is over budget;
	// a segment that has crossed the threshold is closed and a new segment
	// starts at this event's sequence.
	if len(b.segments) > 0 && b.segments[len(b.segments)-1].Bytes >= b.maxSegmentBytes {
		b.segments = append(b.segments, NewSegment(event.Sequence))
	} else if len(b.segments) == 0 {
		b.segments = append(b.segments, NewSegment(event.Sequence))
	}
	last := &b.segments[len(b.segments)-1]
	return last.Append(event)
}

// CompactBefore removes every segment that ends strictly before `sequence`.
// Segments whose range includes `sequence` (the boundary event) are preserved so
// readers never observe a gap straddling the compaction point.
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
