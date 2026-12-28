package store

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
)

func TestSynctestDecisionWaitExpirationAndLateSpanTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := metrics.New()
		lim := memory.NewLimiter(config.MemoryConfig{
			SoftLimitBytes:        1024 * 1024,
			HardLimitBytes:        2 * 1024 * 1024,
			PerSpanOverheadBytes:  64,
			PerTraceOverheadBytes: 128,
		}, m)

		st := NewShardedStore(config.StoreConfig{
			NumShards:             16,
			DecisionWait:          5 * time.Second,
			TickInterval:          100 * time.Millisecond,
			InitialSpansPerTrace:  4,
			LateDecisionCacheSize: 1024,
			LateDecisionTTL:       30 * time.Second,
		}, lim, m)

		var mu sync.Mutex
		var kept []TraceID
		var lateForwarded []TraceID

		eval := stubEvaluator{fn: func(td *TraceData) Decision {
			if td.HasError {
				return Decision{Keep: true, Policy: "errors"}
			}
			return Decision{Keep: false}
		}}

		sched := NewScheduler(
			st,
			eval,
			func(td *TraceData, _ Decision) {
				mu.Lock()
				kept = append(kept, td.ID)
				mu.Unlock()
			},
			func(rec SpanRecord, _ Decision) {
				id, _ := ParseTraceID(rec.Span.GetTraceId())
				mu.Lock()
				lateForwarded = append(lateForwarded, id)
				mu.Unlock()
			},
			m,
		)

		sched.Start()
		defer sched.Stop()
		synctest.Wait()

		var keepID, dropID TraceID
		keepID[0] = 5
		dropID[0] = 9

		if _, err := sched.HandleSpan(keepID, SpanRecord{Span: makeTestSpan(keepID, 100, 200, true)}, time.Now()); err != nil {
			t.Fatalf("HandleSpan keepID: %v", err)
		}
		if _, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 100, 200, false)}, time.Now()); err != nil {
			t.Fatalf("HandleSpan dropID: %v", err)
		}

		time.Sleep(4950 * time.Millisecond)
		synctest.Wait()
		if st.ActiveTraces() != 2 {
			t.Fatalf("expected 2 traces still buffered before decision_wait, got %d", st.ActiveTraces())
		}

		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		if st.ActiveTraces() != 0 || lim.CurrentBytes() != 0 {
			t.Fatalf("expected empty store after decision_wait, active=%d bytes=%d", st.ActiveTraces(), lim.CurrentBytes())
		}
		mu.Lock()
		keptLen := len(kept)
		keptFirst := TraceID{}
		if keptLen > 0 {
			keptFirst = kept[0]
		}
		mu.Unlock()
		if keptLen != 1 || keptFirst != keepID {
			t.Fatalf("expected only keepID sampled, got len=%d id=%v", keptLen, keptFirst)
		}

		time.Sleep(10 * time.Second)
		synctest.Wait()

		resKeep, err := sched.HandleSpan(keepID, SpanRecord{Span: makeTestSpan(keepID, 300, 400, false)}, time.Now())
		if err != nil || !resKeep.LateHit || !resKeep.LateDecision.Keep {
			t.Fatalf("expected late keep cache hit, got %+v err=%v", resKeep, err)
		}
		resDrop, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 300, 400, true)}, time.Now())
		if err != nil || !resDrop.LateHit || resDrop.LateDecision.Keep {
			t.Fatalf("expected late drop cache hit, got %+v err=%v", resDrop, err)
		}

		mu.Lock()
		lateLen := len(lateForwarded)
		mu.Unlock()
		if lateLen != 1 {
			t.Fatalf("expected 1 late span forwarded, got %d", lateLen)
		}
		if lim.CurrentBytes() != 0 {
			t.Fatalf("expected 0 buffered bytes after late hits, got %d", lim.CurrentBytes())
		}

		time.Sleep(21 * time.Second)
		synctest.Wait()

		resAfterTTL, err := sched.HandleSpan(dropID, SpanRecord{Span: makeTestSpan(dropID, 500, 600, false)}, time.Now())
		if err != nil || resAfterTTL.LateHit || !resAfterTTL.NewTrace {
			t.Fatalf("expected cache miss after 30s TTL, got %+v err=%v", resAfterTTL, err)
		}

		sched.DrainAndEvaluate(time.Now())
		if lim.CurrentBytes() != 0 {
			t.Fatalf("expected 0 buffered bytes after final drain, got %d", lim.CurrentBytes())
		}
	})
}

func TestSynctestSoftLimitWakesSchedulerImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lim := memory.NewLimiter(config.MemoryConfig{
			SoftLimitBytes:        700,
			HardLimitBytes:        4096,
			PerSpanOverheadBytes:  100,
			PerTraceOverheadBytes: 150,
		}, nil)

		st := NewShardedStore(config.StoreConfig{
			NumShards:             8,
			DecisionWait:          10 * time.Second,
			TickInterval:          500 * time.Millisecond,
			InitialSpansPerTrace:  4,
			LateDecisionCacheSize: 128,
			LateDecisionTTL:       30 * time.Second,
		}, lim, nil)

		var mu sync.Mutex
		var evaluated int
		eval := stubEvaluator{fn: func(*TraceData) Decision {
			mu.Lock()
			evaluated++
			mu.Unlock()
			return Decision{Keep: true, Policy: "all"}
		}}

		sched := NewScheduler(st, eval, nil, nil, nil)
		sched.Start()
		defer sched.Stop()
		synctest.Wait()

		for i := byte(1); i <= 4; i++ {
			var id TraceID
			id[0] = i
			if _, err := sched.HandleSpan(id, SpanRecord{Span: makeTestSpan(id, 1, 2, false)}, time.Now()); err != nil {
				t.Fatalf("HandleSpan %d: %v", i, err)
			}
		}

		synctest.Wait()

		mu.Lock()
		gotEval := evaluated
		mu.Unlock()
		if gotEval == 0 {
			t.Fatal("expected soft-limit signal to trigger early evaluation before decision_wait")
		}
		if lim.CurrentBytes() >= lim.SoftLimit() {
			t.Fatalf("expected buffered bytes below soft limit, got %d >= %d", lim.CurrentBytes(), lim.SoftLimit())
		}

		sched.DrainAndEvaluate(time.Now())
		if lim.CurrentBytes() != 0 {
			t.Fatalf("expected 0 bytes after drain, got %d", lim.CurrentBytes())
		}
	})
}
