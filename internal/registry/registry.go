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
	Used    int64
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

// UseQuota atomically reserves bytes against the tenant's quota. The reservation
// only succeeds when the tenant exists, is enabled, and has at least bytes of
// remaining quota; otherwise the tenant's usage is left untouched and an error
// is returned so the caller can reject the event before it is persisted.
func (r *Registry) UseQuota(id string, bytes int64) error {
	if id == "" {
		return fmt.Errorf("tenant is required")
	}
	if bytes < 0 {
		return fmt.Errorf("invalid quota bytes")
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
	if tenant.Used+bytes > tenant.Quota {
		return fmt.Errorf("tenant %s quota exceeded", id)
	}
	tenant.Used += bytes
	r.tenants[id] = tenant
	return nil
}

// ReleaseQuota returns previously reserved bytes to the tenant's quota pool. It
// is used to roll back a reservation when the event that claimed the quota is
// ultimately not persisted. It never grows usage past zero and silently no-ops
// for an unknown tenant.
func (r *Registry) ReleaseQuota(id string, bytes int64) {
	if id == "" || bytes <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tenant, ok := r.tenants[id]
	if !ok {
		return
	}
	tenant.Used -= bytes
	if tenant.Used < 0 {
		tenant.Used = 0
	}
	r.tenants[id] = tenant
}

var _ = model.TopicID("")
