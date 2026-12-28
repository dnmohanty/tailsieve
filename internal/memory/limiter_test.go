package memory

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestLimiterWatermarksAndReleaseClamping(t *testing.T) {
	m := metrics.New()
	lim := NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        100,
		HardLimitBytes:        150,
		PerSpanOverheadBytes:  32,
		PerTraceOverheadBytes: 64,
	}, m)

	if st := lim.Reserve(60); st != WatermarkOK {
		t.Fatalf("expected WatermarkOK, got %v", st)
	}
	if st := lim.Reserve(40); st != WatermarkSoftExceeded {
		t.Fatalf("expected WatermarkSoftExceeded at 100, got %v", st)
	}
	if st := lim.Reserve(60); st != WatermarkHardExceeded {
		t.Fatalf("expected WatermarkHardExceeded for 160, got %v", st)
	}
	if got := lim.CurrentBytes(); got != 100 {
		t.Fatalf("expected current bytes to remain 100 after rejection, got %d", got)
	}
	if st := lim.Reserve(50); st != WatermarkSoftExceeded {
		t.Fatalf("expected WatermarkSoftExceeded at exact hard limit 150, got %v", st)
	}
	if lim.CurrentBytes() != 150 {
		t.Fatalf("expected 150 bytes, got %d", lim.CurrentBytes())
	}

	lim.Release(500)
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected release clamp to 0, got %d", lim.CurrentBytes())
	}
}

func TestLimiterSpanBytes(t *testing.T) {
	lim := NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        1000,
		HardLimitBytes:        2000,
		PerSpanOverheadBytes:  128,
		PerTraceOverheadBytes: 256,
	}, nil)

	span := &tracepb.Span{
		TraceId: make([]byte, 16),
		SpanId:  make([]byte, 8),
		Name:    "POST /v1/chat/completions",
	}
	cost := lim.SpanBytes(span)
	if cost <= 128 {
		t.Fatalf("expected proto size plus 128 overhead, got %d", cost)
	}
}

func TestLimiterConcurrentHardCeilingNeverOvershoots(t *testing.T) {
	const (
		hardLimit  int64 = 10000
		chunk      int64 = 137
		goroutines       = 32
		attempts         = 200
	)

	lim := NewLimiter(config.MemoryConfig{
		SoftLimitBytes: 5000,
		HardLimitBytes: hardLimit,
	}, nil)

	var accepted atomic.Int64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			for range attempts {
				st := lim.Reserve(chunk)
				if st != WatermarkHardExceeded {
					accepted.Add(chunk)
				}
				if cur := lim.CurrentBytes(); cur > hardLimit {
					t.Errorf("hard limit overshoot: current=%d limit=%d", cur, hardLimit)
				}
			}
		}()
	}
	wg.Wait()

	if lim.CurrentBytes() != accepted.Load() {
		t.Fatalf("accounting mismatch: current=%d accepted=%d", lim.CurrentBytes(), accepted.Load())
	}
	if lim.CurrentBytes() > hardLimit {
		t.Fatalf("final bytes exceeded hard limit: %d > %d", lim.CurrentBytes(), hardLimit)
	}

	lim.Release(accepted.Load())
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 after full release, got %d", lim.CurrentBytes())
	}
}
