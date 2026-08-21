package consumer

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

type Group struct {
	Name    string
	Topic   string
	Members map[string]string
	CreatedAt time.Time
}

type GroupBook struct {
	mu    sync.RWMutex
	groups map[string]Group
	clock  func() time.Time
}

func NewGroupBook(clock func() time.Time) *GroupBook {
	if clock == nil {
		clock = time.Now
	}
	return &GroupBook{groups: make(map[string]Group), clock: clock}
}

func (b *GroupBook) Register(group, topic, member string) error {
	if group == "" || topic == "" || member == "" {
		return fmt.Errorf("consumer group identity is required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	existing, ok := b.groups[group]
	if !ok {
		existing = Group{Name: group, Topic: topic, Members: make(map[string]string), CreatedAt: b.clock()}
	}
	if existing.Topic != topic {
		return fmt.Errorf("group %s already bound to topic %s", group, existing.Topic)
	}
	existing.Members[member] = b.clock().UTC().Format(time.RFC3339)
	b.groups[group] = existing
	return nil
}

func (b *GroupBook) Leave(group, member string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	existing, ok := b.groups[group]
	if !ok {
		return
	}
	delete(existing.Members, member)
	b.groups[group] = existing
}

func (b *GroupBook) Get(group string) (Group, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	g, ok := b.groups[group]
	if !ok {
		return Group{}, false
	}
	out := g
	out.Members = make(map[string]string, len(g.Members))
	for k, v := range g.Members {
		out.Members[k] = v
	}
	return out, true
}

func (b *GroupBook) List() []Group {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]Group, 0, len(b.groups))
	for _, g := range b.groups {
		copy := g
		copy.Members = make(map[string]string, len(g.Members))
		for k, v := range g.Members {
			copy.Members[k] = v
		}
		out = append(out, copy)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
