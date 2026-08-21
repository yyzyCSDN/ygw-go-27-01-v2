package verifycase

import (
	"testing"
	"time"

	"example.com/pipelineflow/internal/broker"
	"example.com/pipelineflow/internal/model"
	"example.com/pipelineflow/internal/store"
)

func TestPartitionSequenceMonotonic(t *testing.T) {
	now := time.Now()
	ledger := broker.NewPartitionLedger(func() time.Time { return now })
	topic := model.TopicConfig{Name: "events", Tenant: "acme", Partitions: 1, Replication: 1, MaxMessageBytes: 1024}
	parts, err := ledger.Provision(topic, "broker-1")
	if err != nil {
		t.Fatal(err)
	}
	id := string(parts[0].ID)
	if _, err := ledger.Advance(id, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Advance(id, 3); err == nil {
		t.Fatal("sequence regression accepted")
	}
	if _, err := ledger.Advance(id, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Trim(id, 2); err == nil {
		t.Fatal("trim below head accepted")
	}

	st := store.New()
	if err := st.PutPartition(parts[0]); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetPartition(id)
	if !ok {
		t.Fatal("missing partition")
	}
	got.Replicas[0] = "evil"
	again, _ := st.GetPartition(id)
	if again.Replicas[0] != "broker-1" {
		t.Fatalf("partition replica aliased: %v", again.Replicas)
	}
}
