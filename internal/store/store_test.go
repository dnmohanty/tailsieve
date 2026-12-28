package store

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func makeTestSpan(id TraceID, start, end uint64, errStatus bool) *tracepb.Span {
	code := tracepb.Status_STATUS_CODE_OK
	if errStatus {
		code = tracepb.Status_STATUS_CODE_ERROR
	}
	return &tracepb.Span{
		TraceId:           id[:],
		SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Name:              "db.query",
		StartTimeUnixNano: start,
		EndTimeUnixNano:   end,
		Status:            &tracepb.Status{Code: code},
	}
}

func TestShardedStoreAccountingAndDrain(t *testing.T) {
	m := metrics.New()
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        1024 * 1024,
		HardLimitBytes:        2 * 1024 * 1024,
		PerSpanOverheadBytes:  64,
		PerTraceOverheadBytes: 128,
	}, m)

	st := NewShardedStore(config.StoreConfig{
		NumShards:            64,
		InitialSpansPerTrace: 4,
	}, lim, m)

	var id TraceID
	id[0] = 0x7f
	id[15] = 0x01

	if got := st.ShardIndex(id); got != 63 {
		t.Fatalf("expected shard index 63, got %d", got)
	}

	now := time.Now()
	res1, err := st.AddSpan(id, SpanRecord{Span: makeTestSpan(id, 1000, 2500, false)}, now)
	if err != nil || !res1.Added || !res1.NewTrace {
		t.Fatalf("unexpected first AddSpan result: %+v err=%v", res1, err)
	}

	res2, err := st.AddSpan(id, SpanRecord{Span: makeTestSpan(id, 500, 4000, true)}, now)
	if err != nil || !res2.Added || res2.NewTrace {
		t.Fatalf("unexpected second AddSpan result: %+v err=%v", res2, err)
	}

	if st.ActiveTraces() != 1 {
		t.Fatalf("expected 1 active trace, got %d", st.ActiveTraces())
	}
	if lim.CurrentBytes() <= 0 {
		t.Fatalf("expected positive buffered bytes, got %d", lim.CurrentBytes())
	}

	drained := st.DrainAll()
	if len(drained) != 1 {
		t.Fatalf("expected 1 drained trace, got %d", len(drained))
	}
	td := drained[0]
	if len(td.Spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(td.Spans))
	}
	if td.MinStart != 500 || td.MaxEnd != 4000 || !td.HasError {
		t.Fatalf("unexpected trace aggregates: min=%d max=%d err=%v", td.MinStart, td.MaxEnd, td.HasError)
	}
	if st.ActiveTraces() != 0 {
		t.Fatalf("expected 0 active traces after drain, got %d", st.ActiveTraces())
	}
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 buffered bytes after drain, got %d", lim.CurrentBytes())
	}
}

func TestShardedStoreHardLimitRejection(t *testing.T) {
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        200,
		HardLimitBytes:        400,
		PerSpanOverheadBytes:  100,
		PerTraceOverheadBytes: 150,
	}, nil)

	st := NewShardedStore(config.StoreConfig{
		NumShards:            16,
		InitialSpansPerTrace: 4,
	}, lim, nil)

	var id1, id2 TraceID
	id1[0] = 1
	id2[0] = 2

	_, err := st.AddSpan(id1, SpanRecord{Span: makeTestSpan(id1, 10, 20, false)}, time.Now())
	if err != nil {
		t.Fatalf("expected first trace to fit, got %v", err)
	}

	res, err := st.AddSpan(id2, SpanRecord{Span: makeTestSpan(id2, 10, 20, false)}, time.Now())
	if !errors.Is(err, ErrHardMemoryLimit) {
		t.Fatalf("expected ErrHardMemoryLimit, got %v", err)
	}
	if res.Watermark != memory.WatermarkHardExceeded {
		t.Fatalf("expected WatermarkHardExceeded, got %v", res.Watermark)
	}

	drained := st.DrainAll()
	if len(drained) != 1 {
		t.Fatalf("expected only 1 accepted trace, got %d", len(drained))
	}
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected clean 0 bytes after drain, got %d", lim.CurrentBytes())
	}
}

func TestShardedStoreConcurrentIngestAndDrain(t *testing.T) {
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        32 * 1024 * 1024,
		HardLimitBytes:        64 * 1024 * 1024,
		PerSpanOverheadBytes:  128,
		PerTraceOverheadBytes: 256,
	}, nil)

	st := NewShardedStore(config.StoreConfig{
		NumShards:            64,
		InitialSpansPerTrace: 8,
	}, lim, nil)

	const (
		workers    = 16
		tracesPerW = 64
		spansPerT  = 4
	)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			now := time.Now()
			for i := range tracesPerW {
				var id TraceID
				id[0] = byte((workerID*tracesPerW + i) & 0xff)
				id[1] = byte(workerID)
				id[2] = byte(i)
				for s := range spansPerT {
					span := makeTestSpan(id, uint64(s*100+1), uint64((s+1)*100), false)
					if _, err := st.AddSpan(id, SpanRecord{Span: span}, now); err != nil {
						t.Errorf("unexpected AddSpan error: %v", err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()

	if st.ActiveTraces() != workers*tracesPerW {
		t.Fatalf("expected %d active traces, got %d", workers*tracesPerW, st.ActiveTraces())
	}

	drained := st.DrainAll()
	totalSpans := 0
	for _, td := range drained {
		totalSpans += len(td.Spans)
	}
	if totalSpans != workers*tracesPerW*spansPerT {
		t.Fatalf("expected %d total spans, got %d", workers*tracesPerW*spansPerT, totalSpans)
	}
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 buffered bytes after drain, got %d", lim.CurrentBytes())
	}
}
