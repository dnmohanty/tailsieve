package store

import "time"

type lateEntry struct {
	id        TraceID
	decision  Decision
	expiresAt time.Time
	occupied  bool
}

type decisionCache struct {
	slots []lateEntry
	index map[TraceID]int
	head  int
	ttl   time.Duration
	count int
}

func newDecisionCache(capacity int, ttl time.Duration) *decisionCache {
	if capacity <= 0 || ttl <= 0 {
		return nil
	}
	return &decisionCache{
		slots: make([]lateEntry, capacity),
		index: make(map[TraceID]int, capacity),
		ttl:   ttl,
	}
}

func (c *decisionCache) get(id TraceID, now time.Time) (Decision, bool) {
	if c == nil || c.count == 0 {
		return Decision{}, false
	}
	idx, ok := c.index[id]
	if !ok {
		return Decision{}, false
	}
	entry := &c.slots[idx]
	if !now.Before(entry.expiresAt) {
		delete(c.index, id)
		entry.occupied = false
		c.count--
		return Decision{}, false
	}
	return entry.decision, true
}

func (c *decisionCache) put(id TraceID, dec Decision, now time.Time) {
	if c == nil || len(c.slots) == 0 {
		return
	}
	exp := now.Add(c.ttl)
	if idx, ok := c.index[id]; ok {
		c.slots[idx].decision = dec
		c.slots[idx].expiresAt = exp
		return
	}
	slot := &c.slots[c.head]
	if slot.occupied {
		delete(c.index, slot.id)
		c.count--
	}
	*slot = lateEntry{
		id:        id,
		decision:  dec,
		expiresAt: exp,
		occupied:  true,
	}
	c.index[id] = c.head
	c.count++
	c.head = (c.head + 1) % len(c.slots)
}
