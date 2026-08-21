package lease

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

type Lease struct {
	Partition string
	Owner     string
	Token     uint64
	Until     time.Time
}

type Book struct {
	mu    sync.Mutex
	leases map[string]Lease
	next   uint64
	clock  func() time.Time
}

func NewBook(clock func() time.Time) *Book {
	if clock == nil {
		clock = time.Now
	}
	return &Book{leases: make(map[string]Lease), clock: clock}
}

func (b *Book) Acquire(partition, owner string, ttl time.Duration) (Lease, error) {
	if partition == "" || owner == "" || ttl <= 0 {
		return Lease{}, fmt.Errorf("invalid lease request")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	if current, ok := b.leases[partition]; ok && current.Until.After(now) && current.Owner != owner {
		return Lease{}, fmt.Errorf("partition %s leased by %s", partition, current.Owner)
	}
	b.next++
	lease := Lease{Partition: partition, Owner: owner, Token: b.next, Until: now.Add(ttl)}
	b.leases[partition] = lease
	return lease, nil
}

func (b *Book) Renew(lease Lease, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		return Lease{}, fmt.Errorf("invalid lease ttl")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	current, ok := b.leases[lease.Partition]
	if !ok || current.Token != lease.Token || current.Owner != lease.Owner {
		return Lease{}, fmt.Errorf("stale lease for %s", lease.Partition)
	}
	now := b.clock()
	if !current.Until.After(now) {
		delete(b.leases, lease.Partition)
		return Lease{}, fmt.Errorf("lease for %s expired", lease.Partition)
	}
	current.Until = now.Add(ttl)
	b.leases[lease.Partition] = current
	return current, nil
}

func (b *Book) Release(lease Lease) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	current, ok := b.leases[lease.Partition]
	if !ok || current.Token != lease.Token || current.Owner != lease.Owner {
		return false
	}
	delete(b.leases, lease.Partition)
	return true
}

func (b *Book) Snapshot() []Lease {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	out := make([]Lease, 0, len(b.leases))
	for id, lease := range b.leases {
		if !lease.Until.After(now) {
			delete(b.leases, id)
			continue
		}
		out = append(out, lease)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out
}
