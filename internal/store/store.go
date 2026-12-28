package store

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
)

type IngestResult struct {
	Added        bool
	NewTrace     bool
	LateHit      bool
	LateDecision Decision
	Watermark    memory.WatermarkState
}

type shard struct {
	mu       sync.Mutex
	traces   map[TraceID]*TraceData
	wheel    [][]TraceID
	wheelPos int
	cache    *decisionCache
	_        [64]byte
}

type ShardedStore struct {
	shards       []shard
	mask         byte
	initialSpans int
	waitTicks    int
	tickInterval time.Duration
	limiter      *memory.Limiter
	metrics      *metrics.Metrics
	activeTraces atomic.Int64
}

func NewShardedStore(cfg config.StoreConfig, lim *memory.Limiter, m *metrics.Metrics) *ShardedStore {
	numShards := cfg.NumShards
	if numShards <= 0 {
		numShards = 64
	}
	initSpans := cfg.InitialSpansPerTrace
	if initSpans <= 0 {
		initSpans = 8
	}
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = 100 * time.Millisecond
	}
	waitTicks := 1
	if cfg.DecisionWait > 0 {
		waitTicks = int((cfg.DecisionWait + tickInterval - 1) / tickInterval)
		if waitTicks < 1 {
			waitTicks = 1
		}
	}
	wheelSize := waitTicks + 1

	cachePerShard := 0
	if cfg.LateDecisionCacheSize > 0 && cfg.LateDecisionTTL > 0 {
		cachePerShard = (cfg.LateDecisionCacheSize + numShards - 1) / numShards
		if cachePerShard < 1 {
			cachePerShard = 1
		}
	}

	shards := make([]shard, numShards)
	for i := range shards {
		shards[i].traces = make(map[TraceID]*TraceData, 64)
		shards[i].wheel = make([][]TraceID, wheelSize)
		if cachePerShard > 0 {
			shards[i].cache = newDecisionCache(cachePerShard, cfg.LateDecisionTTL)
		}
	}

	return &ShardedStore{
		shards:       shards,
		mask:         byte(numShards - 1),
		initialSpans: initSpans,
		waitTicks:    waitTicks,
		tickInterval: tickInterval,
		limiter:      lim,
		metrics:      m,
	}
}

func (s *ShardedStore) NumShards() int {
	return len(s.shards)
}

func (s *ShardedStore) TickInterval() time.Duration {
	return s.tickInterval
}

func (s *ShardedStore) ShardIndex(id TraceID) int {
	return int(id[0] & s.mask)
}

func (s *ShardedStore) ActiveTraces() int64 {
	return s.activeTraces.Load()
}

func (s *ShardedStore) Limiter() *memory.Limiter {
	return s.limiter
}

func (s *ShardedStore) AddSpan(id TraceID, rec SpanRecord, now time.Time) (IngestResult, error) {
	spanBytes := rec.Bytes
	if spanBytes <= 0 && s.limiter != nil {
		spanBytes = s.limiter.SpanBytes(rec.Span)
	}
	rec.Bytes = spanBytes

	wm := memory.WatermarkOK
	if s.limiter != nil {
		wm = s.limiter.Reserve(spanBytes)
		if wm == memory.WatermarkHardExceeded {
			if s.metrics != nil {
				s.metrics.DroppedSpans.WithLabelValues("hard_limit").Inc()
			}
			return IngestResult{Watermark: wm}, ErrHardMemoryLimit
		}
	}

	sh := &s.shards[s.ShardIndex(id)]
	sh.mu.Lock()
	if sh.cache != nil {
		if dec, hit := sh.cache.get(id, now); hit {
			sh.mu.Unlock()
			if s.limiter != nil {
				s.limiter.Release(spanBytes)
			}
			if s.metrics != nil {
				s.metrics.IngestedSpans.Inc()
				if !dec.Keep {
					s.metrics.DroppedSpans.WithLabelValues("late_drop").Inc()
				}
			}
			return IngestResult{
				LateHit:      true,
				LateDecision: dec,
				Watermark:    wm,
			}, nil
		}
	}

	td, exists := sh.traces[id]
	if !exists {
		var traceOverhead int64
		if s.limiter != nil {
			traceOverhead = s.limiter.TraceOverhead()
			if traceOverhead > 0 {
				ovState := s.limiter.Reserve(traceOverhead)
				if ovState == memory.WatermarkHardExceeded {
					sh.mu.Unlock()
					s.limiter.Release(spanBytes)
					if s.metrics != nil {
						s.metrics.DroppedSpans.WithLabelValues("hard_limit").Inc()
					}
					return IngestResult{Watermark: ovState}, ErrHardMemoryLimit
				}
				if ovState == memory.WatermarkSoftExceeded {
					wm = ovState
				}
			}
		}

		td = &TraceData{
			ID:         id,
			Spans:      make([]SpanRecord, 0, s.initialSpans),
			FirstSeen:  now,
			TotalBytes: traceOverhead,
		}
		sh.traces[id] = td
		dueIdx := (sh.wheelPos + s.waitTicks) % len(sh.wheel)
		sh.wheel[dueIdx] = append(sh.wheel[dueIdx], id)
		s.activeTraces.Add(1)
		if s.metrics != nil {
			s.metrics.IngestedTraces.Inc()
			s.metrics.ActiveBufferedTraces.Inc()
		}
	}
	td.appendSpan(rec)
	sh.mu.Unlock()

	if s.metrics != nil {
		s.metrics.IngestedSpans.Inc()
	}

	return IngestResult{
		Added:     true,
		NewTrace:  !exists,
		Watermark: wm,
	}, nil
}

func (s *ShardedStore) RemoveTrace(id TraceID) *TraceData {
	sh := &s.shards[s.ShardIndex(id)]
	sh.mu.Lock()
	td, exists := sh.traces[id]
	if exists {
		delete(sh.traces, id)
	}
	sh.mu.Unlock()

	if !exists {
		return nil
	}

	s.activeTraces.Add(-1)
	if s.limiter != nil {
		s.limiter.Release(td.TotalBytes)
	}
	if s.metrics != nil {
		s.metrics.ActiveBufferedTraces.Dec()
	}
	return td
}

func (s *ShardedStore) SweepShardTick(shardIdx int) []*TraceData {
	sh := &s.shards[shardIdx]
	var expired []*TraceData
	var releasedBytes int64
	var removedCount int64

	sh.mu.Lock()
	sh.wheelPos = (sh.wheelPos + 1) % len(sh.wheel)
	bucket := sh.wheel[sh.wheelPos]
	if len(bucket) > 0 {
		for _, id := range bucket {
			td, exists := sh.traces[id]
			if !exists {
				continue
			}
			delete(sh.traces, id)
			expired = append(expired, td)
			releasedBytes += td.TotalBytes
			removedCount++
		}
		if cap(bucket) > 4096 {
			sh.wheel[sh.wheelPos] = nil
		} else {
			sh.wheel[sh.wheelPos] = bucket[:0]
		}
	}
	sh.mu.Unlock()

	if removedCount > 0 {
		s.activeTraces.Add(-removedCount)
		if s.limiter != nil {
			s.limiter.Release(releasedBytes)
		}
		if s.metrics != nil {
			s.metrics.ActiveBufferedTraces.Sub(float64(removedCount))
		}
	}

	return expired
}

func (s *ShardedStore) EvictOldestUntil(targetBytes int64) []*TraceData {
	if s.limiter == nil || s.limiter.CurrentBytes() <= targetBytes {
		return nil
	}

	var evicted []*TraceData
	for offset := 1; offset <= s.waitTicks; offset++ {
		if s.limiter.CurrentBytes() <= targetBytes {
			break
		}
		for i := range s.shards {
			if s.limiter.CurrentBytes() <= targetBytes {
				break
			}
			sh := &s.shards[i]
			var shardReleased int64
			var shardRemoved int64

			sh.mu.Lock()
			slotIdx := (sh.wheelPos + offset) % len(sh.wheel)
			bucket := sh.wheel[slotIdx]
			if len(bucket) > 0 {
				rem := bucket[:0]
				for idx, id := range bucket {
					td, exists := sh.traces[id]
					if !exists {
						continue
					}
					delete(sh.traces, id)
					evicted = append(evicted, td)
					shardReleased += td.TotalBytes
					shardRemoved++
					if s.limiter.CurrentBytes()-shardReleased <= targetBytes {
						rem = append(rem, bucket[idx+1:]...)
						break
					}
				}
				if len(rem) == 0 && cap(bucket) > 4096 {
					sh.wheel[slotIdx] = nil
				} else {
					sh.wheel[slotIdx] = rem
				}
			}
			sh.mu.Unlock()

			if shardRemoved > 0 {
				s.activeTraces.Add(-shardRemoved)
				s.limiter.Release(shardReleased)
				if s.metrics != nil {
					s.metrics.ActiveBufferedTraces.Sub(float64(shardRemoved))
				}
			}
		}
	}

	return evicted
}

func (s *ShardedStore) RecordShardDecisions(shardIdx int, items []TraceDecision, now time.Time) {
	if len(items) == 0 {
		return
	}
	sh := &s.shards[shardIdx]
	sh.mu.Lock()
	if sh.cache != nil {
		for i := range items {
			sh.cache.put(items[i].ID, items[i].Decision, now)
		}
	}
	sh.mu.Unlock()
}

func (s *ShardedStore) RecordDecisions(items []TraceDecision, now time.Time) {
	for i := range items {
		sh := &s.shards[s.ShardIndex(items[i].ID)]
		sh.mu.Lock()
		if sh.cache != nil {
			sh.cache.put(items[i].ID, items[i].Decision, now)
		}
		sh.mu.Unlock()
	}
}

func (s *ShardedStore) DrainAll() []*TraceData {
	var drained []*TraceData
	var releasedBytes int64
	var removedCount int64

	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		if len(sh.traces) > 0 {
			for id, td := range sh.traces {
				drained = append(drained, td)
				releasedBytes += td.TotalBytes
				removedCount++
				delete(sh.traces, id)
			}
		}
		for b := range sh.wheel {
			sh.wheel[b] = nil
		}
		sh.mu.Unlock()
	}

	if removedCount > 0 {
		s.activeTraces.Add(-removedCount)
		if s.limiter != nil {
			s.limiter.Release(releasedBytes)
		}
		if s.metrics != nil {
			s.metrics.ActiveBufferedTraces.Sub(float64(removedCount))
		}
	}

	return drained
}
