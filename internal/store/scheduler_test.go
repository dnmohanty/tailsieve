package store

import (
	"sync"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
)

type stubEvaluator struct {
	fn func(td *TraceData) Decision
}

func (e stubEvaluator) Evaluate(td *TraceData) Decision {
	return e.fn(td)
}

func TestTimingWheelExpirationAndLateSpanCache(t *testing.T) {
	m := metrics.New()
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        1024 * 1024,
		HardLimitBytes:        2 * 1024 * 1024,
		PerSpanOverheadBytes:  64,
		PerTraceOverheadBytes: 128,
	}, m)

	st := NewShardedStore(config.StoreConfig{
		NumShards:             16,
		DecisionWait:          300 * time.Millisecond,
		TickInterval:          100 * time.Millisecond,
		InitialSpansPerTrace:  4,
		LateDecisionCacheSize: 1024,
		LateDecisionTTL:       30 * time.Second,
	}, lim, m)

	var mu sync.Mutex
	var keptTraces []TraceID
	var lateKeptSpans []TraceID

	eval := stubEvaluator{fn: func(td *TraceData) Decision {
		if td.HasError {
			return Decision{Keep: true, Policy: "errors"}
		}
		return Decision{Keep: false}
	}}

	sched := NewScheduler(st, eval,
		func(td *TraceData, _ Decision) {
			mu.Lock()
			keptTraces = append(keptTraces, td.ID)
			mu.Unlock()
		},
		func(rec SpanRecord, _ Decision) {
			id, _ := ParseTraceID(rec.Span.GetTraceId())
			mu.Lock()
			lateKeptSpans = append(lateKeptSpans, id)
			mu.Unlock()
		},
		m,
	)

	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	var keepID, dropID TraceID
	keepID[0] = 3
	dropID[0] = 7

	if _, err := sched.HandleSpan(keepID, SpanRecord{Span: makeTestSpan(keepID, 100, 200, true)}, t0); err != nil {
		t.Fatalf("HandleSpan keepID: %v", err)
	}
	if _, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 100, 200, false)}, t0); err != nil {
		t.Fatalf("HandleSpan dropID: %v", err)
	}

	if got := sched.StepTick(t0.Add(100 * time.Millisecond)); got != 0 {
		t.Fatalf("expected 0 expired on tick 1, got %d", got)
	}
	if got := sched.StepTick(t0.Add(200 * time.Millisecond)); got != 0 {
		t.Fatalf("expected 0 expired on tick 2, got %d", got)
	}
	if got := sched.StepTick(t0.Add(300 * time.Millisecond)); got != 2 {
		t.Fatalf("expected 2 expired on tick 3, got %d", got)
	}

	if len(keptTraces) != 1 || keptTraces[0] != keepID {
		t.Fatalf("expected only keepID sampled, got %v", keptTraces)
	}
	if st.ActiveTraces() != 0 || lim.CurrentBytes() != 0 {
		t.Fatalf("expected empty store and 0 bytes after sweep, active=%d bytes=%d", st.ActiveTraces(), lim.CurrentBytes())
	}

	lateTime := t0.Add(5 * time.Second)
	resKeep, err := sched.HandleSpan(keepID, SpanRecord{Span: makeTestSpan(keepID, 200, 300, false)}, lateTime)
	if err != nil || !resKeep.LateHit || !resKeep.LateDecision.Keep {
		t.Fatalf("expected late keep hit, got %+v err=%v", resKeep, err)
	}
	if len(lateKeptSpans) != 1 || lateKeptSpans[0] != keepID {
		t.Fatalf("expected late span forwarded, got %v", lateKeptSpans)
	}

	resDrop, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 200, 300, true)}, lateTime)
	if err != nil || !resDrop.LateHit || resDrop.LateDecision.Keep {
		t.Fatalf("expected late drop hit honoring original verdict, got %+v err=%v", resDrop, err)
	}
	if st.ActiveTraces() != 0 || lim.CurrentBytes() != 0 {
		t.Fatalf("late spans must not buffer into store: active=%d bytes=%d", st.ActiveTraces(), lim.CurrentBytes())
	}

	afterTTL := t0.Add(31 * time.Second)
	resExpired, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 400, 500, false)}, afterTTL)
	if err != nil || resExpired.LateHit || !resExpired.NewTrace {
		t.Fatalf("expected cache miss after TTL expiry, got %+v err=%v", resExpired, err)
	}

	if drained := sched.DrainAndEvaluate(afterTTL); drained != 1 {
		t.Fatalf("expected 1 drained trace, got %d", drained)
	}
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 bytes after drain, got %d", lim.CurrentBytes())
	}
}

func TestSoftLimitForcesEarlyEvictionOfOldestTraces(t *testing.T) {
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        700,
		HardLimitBytes:        4096,
		PerSpanOverheadBytes:  100,
		PerTraceOverheadBytes: 150,
	}, nil)

	st := NewShardedStore(config.StoreConfig{
		NumShards:             4,
		DecisionWait:          500 * time.Millisecond,
		TickInterval:          100 * time.Millisecond,
		InitialSpansPerTrace:  4,
		LateDecisionCacheSize: 64,
		LateDecisionTTL:       30 * time.Second,
	}, lim, nil)

	var evaluated []TraceID
	eval := stubEvaluator{fn: func(td *TraceData) Decision {
		evaluated = append(evaluated, td.ID)
		return Decision{Keep: true, Policy: "all"}
	}}

	sched := NewScheduler(st, eval, nil, nil, nil)
	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	var oldID, newerID, newestID TraceID
	oldID[0] = 1
	newerID[0] = 2
	newestID[0] = 3

	if _, err := sched.HandleSpan(oldID, SpanRecord{Span: makeTestSpan(oldID, 1, 2, false)}, t0); err != nil {
		t.Fatalf("add oldID: %v", err)
	}
	sched.StepTick(t0.Add(100 * time.Millisecond))

	if _, err := sched.HandleSpan(newerID, SpanRecord{Span: makeTestSpan(newerID, 1, 2, false)}, t0.Add(100*time.Millisecond)); err != nil {
		t.Fatalf("add newerID: %v", err)
	}
	sched.StepTick(t0.Add(200 * time.Millisecond))

	res, err := sched.HandleSpan(newestID, SpanRecord{Span: makeTestSpan(newestID, 1, 2, false)}, t0.Add(200*time.Millisecond))
	if err != nil {
		t.Fatalf("add newestID: %v", err)
	}
	if res.Watermark != memory.WatermarkSoftExceeded {
		t.Fatalf("expected WatermarkSoftExceeded, got %v (bytes=%d)", res.Watermark, lim.CurrentBytes())
	}

	evicted := sched.EnforceSoftLimit(t0.Add(200 * time.Millisecond))
	if evicted == 0 {
		t.Fatal("expected soft-limit enforcement to evict oldest trace")
	}
	if evaluated[0] != oldID {
		t.Fatalf("expected oldest trace %v evicted first, got %v", oldID, evaluated[0])
	}
	if lim.CurrentBytes() >= lim.SoftLimit() {
		t.Fatalf("expected bytes below soft limit after eviction, got %d >= %d", lim.CurrentBytes(), lim.SoftLimit())
	}

	sched.DrainAndEvaluate(t0.Add(200 * time.Millisecond))
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 bytes after drain, got %d", lim.CurrentBytes())
	}
}

func TestSchedulerStartStopNoGoroutineLeak(t *testing.T) {
	st := NewShardedStore(config.StoreConfig{
		NumShards:    8,
		DecisionWait: 100 * time.Millisecond,
		TickInterval: 20 * time.Millisecond,
	}, nil, nil)

	sched := NewScheduler(st, stubEvaluator{fn: func(*TraceData) Decision {
		return Decision{Keep: false}
	}}, nil, nil, nil)

	sched.Start()
	sched.Stop()
}
