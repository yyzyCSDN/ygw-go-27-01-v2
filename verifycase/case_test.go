package verifycase

import (
	"testing"
	"time"

	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/retention"
)

func TestRetentionProtectsActiveReference(t *testing.T) {
	now := time.Now()
	partitions := func(topic string) []model.Partition {
		return []model.Partition{{ID: "p1", Topic: model.TopicID("t"), Index: 0, HeadSequence: 1, TailSequence: 10, Bytes: 2000}}
	}
	segments := func(partition string) []uint64 {
		if partition == "p1" {
			return []uint64{4}
		}
		return nil
	}
	scanner := retention.NewScanner(partitions, segments, func() time.Time { return now })
	policies := retention.NewPolicyBook()
	if err := policies.Set("t", model.Retention{KeepBytes: 500, KeepDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	plan, ok := policies.ClonePlan("t", map[string]uint64{"p1": 10})
	if !ok {
		t.Fatal("missing plan")
	}
	plan.ProtectedRefs["p1"] = 0
	plan2, ok := policies.ClonePlan("t", map[string]uint64{"p1": 10})
	if !ok {
		t.Fatal("missing second plan")
	}
	if plan2.ProtectedRefs["p1"] != 10 {
		t.Fatal("protected refs aliased")
	}
	expired, err := scanner.Scan(plan2)
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 0 {
		t.Fatalf("protected partition expired: %+v", expired)
	}
}
