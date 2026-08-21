package verifycase

import (
	"testing"
	"time"

	"example.com/pipelineflow/internal/consumer"
	"example.com/pipelineflow/internal/model"
)

func TestConsumerOffsetMonotonic(t *testing.T) {
	now := time.Now()
	book := consumer.NewCursorBook()
	off := model.Offset{Group: "g", Topic: "events", Partition: "p1", Sequence: 500, UpdatedAt: now}
	if err := book.Commit(off); err != nil {
		t.Fatal(err)
	}
	off.Sequence = 480
	if err := book.Commit(off); err == nil {
		t.Fatal("offset regression accepted")
	}

	groups := consumer.NewGroupBook(func() time.Time { return now })
	if err := groups.Register("g", "events", "m1"); err != nil {
		t.Fatal(err)
	}
	if err := groups.Register("g", "other", "m2"); err == nil {
		t.Fatal("group rebinding accepted")
	}
	if err := groups.Register("g", "events", "m2"); err != nil {
		t.Fatal(err)
	}
	got, ok := groups.Get("g")
	if !ok {
		t.Fatal("missing group")
	}
	got.Members["m3"] = "x"
	again, _ := groups.Get("g")
	if _, exists := again.Members["m3"]; exists {
		t.Fatal("group member map aliased")
	}
}
