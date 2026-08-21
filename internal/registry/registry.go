package registry

import (
	"fmt"
	"sort"
	"sync"

	"example.com/pipelineflow/internal/model"
)

type TenantState struct {
	ID      string
	Enabled bool
	Quota   int64
}

type Registry struct {
	mu      sync.RWMutex
	tenants map[string]TenantState
}

func New() *Registry {
	return &Registry{tenants: make(map[string]TenantState)}
}

func (r *Registry) Set(tenant TenantState) error {
	if tenant.ID == "" || tenant.Quota <= 0 {
		return fmt.Errorf("invalid tenant state")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tenants[tenant.ID] = tenant
	return nil
}

func (r *Registry) Get(id string) (TenantState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	tenant, ok := r.tenants[id]
	return tenant, ok
}

func (r *Registry) Enabled(id string) bool {
	tenant, ok := r.Get(id)
	return ok && tenant.Enabled
}

func (r *Registry) List() []TenantState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]TenantState, 0, len(r.tenants))
	for _, tenant := range r.tenants {
		out = append(out, tenant)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (r *Registry) UseQuota(id string, bytes int64) error {
	if bytes < 0 {
		return fmt.Errorf("negative quota use")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tenant, ok := r.tenants[id]
	if !ok {
		return fmt.Errorf("tenant %s not found", id)
	}
	if !tenant.Enabled {
		return fmt.Errorf("tenant %s is disabled", id)
	}
	if tenant.Quota < bytes {
		return fmt.Errorf("tenant %s quota exceeded", id)
	}
	tenant.Quota -= bytes
	r.tenants[id] = tenant
	return nil
}

var _ = model.TopicID("")
