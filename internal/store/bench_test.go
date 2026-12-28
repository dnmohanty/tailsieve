package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

type naiveGlobalStore struct {
	mu      sync.Mutex
	traces  map[TraceID]*TraceData
	limiter *memory.Limiter
}

func newNaiveGlobalStore(lim *memory.Limiter) *naiveGlobalStore {
	return &naiveGlobalStore{
		traces:  make(map[TraceID]*TraceData),
		limiter: lim,
	}
}

func (n *naiveGlobalStore) AddSpan(id TraceID, rec SpanRecord, now time.Time) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	cost := n.limiter.SpanBytes(rec.Span)
	rec.Bytes = cost
	if n.limiter.Reserve(cost) == memory.WatermarkHardExceeded {
		return ErrHardMemoryLimit
	}
	td, ok := n.traces[id]
	if !ok {
		ov := n.limiter.TraceOverhead()
		if ov > 0 && n.limiter.Reserve(ov) == memory.WatermarkHardExceeded {
			n.limiter.Release(cost)
			return ErrHardMemoryLimit
		}
		td = &TraceData{
			ID:         id,
			FirstSeen:  now,
			TotalBytes: ov,
		}
		n.traces[id] = td
	}
	td.appendSpan(rec)
	return nil
}

func buildBenchSpans(count int) ([]TraceID, []*tracepb.Span) {
	ids := make([]TraceID, count)
	spans := make([]*tracepb.Span, count)
	for i := range count {
		var id TraceID
		id[0] = byte(i & 0xff)
		id[1] = byte((i >> 8) & 0xff)
		id[2] = byte((i >> 16) & 0xff)
		ids[i] = id
		spans[i] = &tracepb.Span{
			TraceId:           id[:],
			SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, byte(i)},
			Name:              "http.request",
			StartTimeUnixNano: 1000,
			EndTimeUnixNano:   2000,
		}
	}
	return ids, spans
}

func BenchmarkTraceStoreIngest(b *testing.B) {
	const keySpace = 4096
	ids, spans := buildBenchSpans(keySpace)
	now := time.Now()

	for _, producers := range []int{16, 32, 64} {
		b.Run(fmt.Sprintf("impl=naive/producers=%d", producers), func(b *testing.B) {
			lim := memory.NewLimiter(config.MemoryConfig{
				SoftLimitBytes:        1 << 40,
				HardLimitBytes:        2 << 40,
				PerSpanOverheadBytes:  128,
				PerTraceOverheadBytes: 256,
			}, nil)
			st := newNaiveGlobalStore(lim)
			b.ReportAllocs()
			b.ResetTimer()

			var wg sync.WaitGroup
			wg.Add(producers)
			base := b.N / producers
			rem := b.N % producers
			for p := range producers {
				iters := base
				if p < rem {
					iters++
				}
				go func(worker, n int) {
					defer wg.Done()
					offset := worker * 131
					for i := range n {
						idx := (offset + i) & (keySpace - 1)
						_ = st.AddSpan(ids[idx], SpanRecord{Span: spans[idx]}, now)
					}
				}(p, iters)
			}
			wg.Wait()
		})

		b.Run(fmt.Sprintf("impl=sharded64/producers=%d", producers), func(b *testing.B) {
			lim := memory.NewLimiter(config.MemoryConfig{
				SoftLimitBytes:        1 << 40,
				HardLimitBytes:        2 << 40,
				PerSpanOverheadBytes:  128,
				PerTraceOverheadBytes: 256,
			}, nil)
			st := NewShardedStore(config.StoreConfig{
				NumShards:            64,
				DecisionWait:         5 * time.Second,
				TickInterval:         100 * time.Millisecond,
				InitialSpansPerTrace: 8,
			}, lim, nil)
			b.ReportAllocs()
			b.ResetTimer()

			var wg sync.WaitGroup
			wg.Add(producers)
			base := b.N / producers
			rem := b.N % producers
			for p := range producers {
				iters := base
				if p < rem {
					iters++
				}
				go func(worker, n int) {
					defer wg.Done()
					offset := worker * 131
					for i := range n {
						idx := (offset + i) & (keySpace - 1)
						_, _ = st.AddSpan(ids[idx], SpanRecord{Span: spans[idx]}, now)
					}
				}(p, iters)
			}
			wg.Wait()
		})
	}
}
