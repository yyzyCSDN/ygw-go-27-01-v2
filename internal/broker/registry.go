package broker

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"example.com/pipelineflow/internal/model"
)

type Registry struct {
	mu     sync.RWMutex
	topics map[string]model.TopicConfig
	clock  func() time.Time
}

func NewRegistry(clock func() time.Time) *Registry {
	if clock == nil {
		clock = time.Now
	}
	return &Registry{topics: make(map[string]model.TopicConfig), clock: clock}
}

func (r *Registry) Create(config model.TopicConfig) error {
	name := strings.TrimSpace(config.Name)
	if name == "" || config.Tenant == "" || config.Partitions <= 0 || config.Replication <= 0 {
		return fmt.Errorf("invalid topic definition")
	}
	config.Name = name
	config.CreatedAt = r.clock()
	config.UpdatedAt = config.CreatedAt
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.topics[name]; ok {
		return fmt.Errorf("topic %s already exists", name)
	}
	r.topics[name] = model.CloneConfig(config)
	return nil
}

func (r *Registry) Replace(name string, config model.TopicConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.topics[name]
	if !ok {
		return fmt.Errorf("topic %s not found", name)
	}
	config.Name = name
	config.Tenant = current.Tenant
	config.CreatedAt = current.CreatedAt
	config.UpdatedAt = r.clock()
	r.topics[name] = model.CloneConfig(config)
	return nil
}

func (r *Registry) Get(name string) (model.TopicConfig, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.topics[name]
	return model.CloneConfig(t), ok
}

func (r *Registry) List() []model.TopicConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]model.TopicConfig, 0, len(r.topics))
	for _, t := range r.topics {
		out = append(out, model.CloneConfig(t))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *Registry) ListForTenant(tenant string) []model.TopicConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]model.TopicConfig, 0)
	for _, t := range r.topics {
		if string(t.Tenant) == tenant {
			out = append(out, model.CloneConfig(t))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *Registry) Delete(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.topics[name]; !ok {
		return fmt.Errorf("topic %s not found", name)
	}
	delete(r.topics, name)
	return nil
}

func (r *Registry) Snapshot() []model.TopicConfig {
	return r.List()
}
