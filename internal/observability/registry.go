package observability

import (
	"sort"
	"sync"
	"time"
)

type Outcome string

const (
	OutcomeProduced Outcome = "produced"
	OutcomeConsumed Outcome = "consumed"
	OutcomeFailed   Outcome = "failed"
	OutcomeRetried  Outcome = "retried"
)

type Sample struct {
	Topic   string
	Tenant  string
	Outcome Outcome
	Bytes   int64
	Latency time.Duration
	At      time.Time
}

type TopicMetrics struct {
	Topic        string        `json:"topic"`
	Produced     int64         `json:"produced"`
	Consumed     int64         `json:"consumed"`
	Failed       int64         `json:"failed"`
	Retried      int64         `json:"retried"`
	Bytes        int64         `json:"bytes"`
	TotalLatency time.Duration `json:"total_latency"`
	LastEventAt  time.Time     `json:"last_event_at"`
}

type Registry struct {
	mu      sync.RWMutex
	topics  map[string]TopicMetrics
	recent  []Sample
	limit   int
}

func NewRegistry(limit int) *Registry {
	if limit < 1 {
		limit = 100
	}
	return &Registry{topics: make(map[string]TopicMetrics), limit: limit}
}

func (r *Registry) Record(sample Sample) {
	if sample.Topic == "" || sample.At.IsZero() {
		return
	}
	r.mu.Lock()
	metrics := r.topics[sample.Topic]
	metrics.Topic = sample.Topic
	switch sample.Outcome {
	case OutcomeProduced:
		metrics.Produced++
	case OutcomeConsumed:
		metrics.Consumed++
	case OutcomeFailed:
		metrics.Failed++
	case OutcomeRetried:
		metrics.Retried++
	}
	metrics.Bytes += sample.Bytes
	metrics.TotalLatency += sample.Latency
	if sample.At.After(metrics.LastEventAt) {
		metrics.LastEventAt = sample.At
	}
	r.topics[sample.Topic] = metrics
	r.recent = append(r.recent, sample)
	if len(r.recent) > r.limit {
		copy(r.recent, r.recent[len(r.recent)-r.limit:])
		r.recent = r.recent[:r.limit]
	}
	r.mu.Unlock()
}

func (r *Registry) Topic(name string) (TopicMetrics, bool) {
	r.mu.RLock()
	metrics, ok := r.topics[name]
	r.mu.RUnlock()
	return metrics, ok
}

func (r *Registry) All() []TopicMetrics {
	r.mu.RLock()
	result := make([]TopicMetrics, 0, len(r.topics))
	for _, metrics := range r.topics {
		result = append(result, metrics)
	}
	r.mu.RUnlock()
	sort.Slice(result, func(i, j int) bool { return result[i].Topic < result[j].Topic })
	return result
}

func (r *Registry) Recent(since time.Time) []Sample {
	r.mu.RLock()
	result := make([]Sample, 0)
	for _, sample := range r.recent {
		if !since.IsZero() && sample.At.Before(since) {
			continue
		}
		result = append(result, sample)
	}
	r.mu.RUnlock()
	return result
}

func (r *Registry) ErrorRate(topic string) float64 {
	metrics, ok := r.Topic(topic)
	if !ok {
		return 0
	}
	total := metrics.Consumed + metrics.Failed
	if total == 0 {
		return 0
	}
	return float64(metrics.Failed) / float64(total)
}

func (r *Registry) AverageLatency(topic string) time.Duration {
	metrics, ok := r.Topic(topic)
	if !ok || metrics.Consumed == 0 {
		return 0
	}
	return metrics.TotalLatency / time.Duration(metrics.Consumed)
}
