package retention

import (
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
		ProtectedRefs: protected,
	}
	return plan, true
}
