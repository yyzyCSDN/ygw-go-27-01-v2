package journal

import (
	"testing"
	"time"

	"example.com/pipelineflow/internal/model"
)

var producedAt = time.Unix(1700000000, 0)

func mustAppend(t *testing.T, b *SegmentBook, seq uint64, payload []byte) {
	t.Helper()
	if err := b.Append(model.Event{Sequence: seq, Topic: "t", Partition: "p", Key: "k", Payload: payload, ProducedAt: producedAt}); err != nil {
		t.Fatalf("append seq %d: %v", seq, err)
	}
}

func TestSegmentBookRollsAtThreshold(t *testing.T) {
	b := NewSegmentBook().WithMaxSegmentBytes(128)
	// Each event carries 64 bytes of payload; two events (128 bytes) reach the
	// threshold, so the third must open a fresh segment rather than be stuffed
	// into the now-full one.
	for seq := uint64(1); seq <= 3; seq++ {
		mustAppend(t, b, seq, make([]byte, 64))
	}
	if got := b.Size(); got != 2 {
		t.Fatalf("expected 2 segments after rollover, got %d", got)
	}
	segs := b.Segments()
	if segs[0].From != 1 || segs[0].To != 2 {
		t.Fatalf("segment 0 range = [%d,%d], want [1,2]", segs[0].From, segs[0].To)
	}
	if segs[1].From != 3 || segs[1].To != 3 {
		t.Fatalf("segment 1 range = [%d,%d], want [3,3]", segs[1].From, segs[1].To)
	}
}

func TestSegmentBookNoRollBelowThreshold(t *testing.T) {
	b := NewSegmentBook().WithMaxSegmentBytes(128)
	for seq := uint64(1); seq <= 2; seq++ {
		mustAppend(t, b, seq, make([]byte, 32))
	}
	if got := b.Size(); got != 1 {
		t.Fatalf("expected single segment below threshold, got %d", got)
	}
}

func TestCompactBeforeKeepsBoundarySegment(t *testing.T) {
	b := NewSegmentBook().WithMaxSegmentBytes(128)
	// Segments: [1,2], [3,4], [5,6]
	for seq := uint64(1); seq <= 6; seq++ {
		mustAppend(t, b, seq, make([]byte, 64))
	}
	removed := b.CompactBefore(3)
	if removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	segs := b.Segments()
	if len(segs) != 2 {
		t.Fatalf("expected 2 segments after compact, got %d", len(segs))
	}
	if segs[0].From != 3 || segs[0].To != 4 {
		t.Fatalf("first remaining segment = [%d,%d], want [3,4]", segs[0].From, segs[0].To)
	}
}

func TestLogCompactRetainsBoundaryEvent(t *testing.T) {
	l := New()
	for seq := uint64(1); seq <= 5; seq++ {
		if _, err := l.Append(model.Event{Topic: "t", Partition: "p", Key: "k", Payload: []byte("x"), ProducedAt: producedAt}); err != nil {
			t.Fatalf("append %d: %v", seq, err)
		}
	}
	// All five events fit in a single segment, so Compact(3) drops no whole
	// segment — but it must still delete the events strictly below the boundary
	// while retaining the boundary event itself so reads stay contiguous.
	removed := l.Compact(3)
	if removed != 0 {
		t.Fatalf("removed = %d, want 0 (single segment spans boundary)", removed)
	}
	if _, ok := l.events[2]; ok {
		t.Fatalf("event seq 2 below boundary was not dropped")
	}
	if _, ok := l.events[3]; !ok {
		t.Fatalf("boundary event seq 3 was dropped by Compact")
	}
	got := l.Read(2, 1)
	if len(got) != 1 || got[0].Sequence != 3 {
		t.Fatalf("Read(after=2) = %v, want seq 3", got)
	}
}
