package retention

import (
	"fmt"
	"time"

	"example.com/pipelineflow/internal/model"
)

type Plan struct {
	Topic         string
	KeepBytes     int64
	KeepDuration  time.Duration
	ProtectedRefs map[string]uint64
}

type PolicyBook struct {
	plans map[string]model.Retention
}

func NewPolicyBook() *PolicyBook {
	return &PolicyBook{plans: make(map[string]model.Retention)}
}

func (b *PolicyBook) Set(topic string, policy model.Retention) error {
	if topic == "" || policy.KeepBytes <= 0 || policy.KeepDuration <= 0 {
		return fmt.Errorf("invalid retention policy")
	}
	b.plans[topic] = policy
	return nil
}

func (b *PolicyBook) Get(topic string) (model.Retention, bool) {
	policy, ok := b.plans[topic]
	return policy, ok
}

func (b *PolicyBook) ClonePlan(topic string, protected map[string]uint64) (Plan, bool) {
	policy, ok := b.plans[topic]
	if !ok {
		return Plan{}, false
	}
	plan := Plan{
		Topic:        topic,
		KeepBytes:    policy.KeepBytes,
		KeepDuration: policy.KeepDuration,
		ProtectedRefs: make(map[string]uint64),
	}
	for partition, seq := range protected {
		plan.ProtectedRefs[partition] = seq
	}
	return plan, true
}
