package verifycase

import (
	"bytes"
	"testing"
	"time"

	"example.com/pipelineflow/internal/journal"
	"example.com/pipelineflow/internal/model"
)

func TestSegmentRolloverPreservesOrder(t *testing.T) {
	log := journal.New()
	now := time.Now()
	payload := bytes.Repeat([]byte("x"), 12*1024)
	var boundary uint64
	for i := 1; i <= 100; i++ {
		event := model.Event{Topic: "events", Partition: "p1", Key: "k", Payload: payload, ProducedAt: now}
		stored, err := log.Append(event)
		if err != nil {
			t.Fatal(err)
		}
		if i == 90 {
			boundary = stored.Sequence
		}
	}
	segments := log.Segments()
	if len(segments) <= 1 {
		t.Fatalf("segment did not roll over: %d segments", len(segments))
	}
	_ = log.Compact(boundary)
	after := log.Read(boundary-1, 2)
	if len(after) == 0 || after[0].Sequence != boundary {
		t.Fatalf("boundary event dropped: %+v", after)
	}
}
