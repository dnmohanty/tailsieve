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
	Added     bool
	NewTrace  bool
	Watermark memory.WatermarkState
}

type shard struct {
	mu     sync.Mutex
	traces map[TraceID]*TraceData
	_      [64]byte
}

type ShardedStore struct {
	shards       []shard
	mask         byte
	initialSpans int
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

	shards := make([]shard, numShards)
	for i := range shards {
		shards[i].traces = make(map[TraceID]*TraceData, 64)
	}

	return &ShardedStore{
		shards:       shards,
		mask:         byte(numShards - 1),
		initialSpans: initSpans,
		limiter:      lim,
		metrics:      m,
	}
}

func (s *ShardedStore) NumShards() int {
	return len(s.shards)
}

func (s *ShardedStore) ShardIndex(id TraceID) int {
	return int(id[0] & s.mask)
}

func (s *ShardedStore) ActiveTraces() int64 {
	return s.activeTraces.Load()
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
