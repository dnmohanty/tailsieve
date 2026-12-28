package memory

import (
	"sync/atomic"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

type WatermarkState uint8

const (
	WatermarkOK WatermarkState = iota
	WatermarkSoftExceeded
	WatermarkHardExceeded
)

func (w WatermarkState) String() string {
	switch w {
	case WatermarkOK:
		return "ok"
	case WatermarkSoftExceeded:
		return "soft_exceeded"
	case WatermarkHardExceeded:
		return "hard_exceeded"
	default:
		return "unknown"
	}
}

type Limiter struct {
	softLimit        int64
	hardLimit        int64
	perSpanOverhead  int64
	perTraceOverhead int64
	current          atomic.Int64
	metrics          *metrics.Metrics
}

func NewLimiter(cfg config.MemoryConfig, m *metrics.Metrics) *Limiter {
	return &Limiter{
		softLimit:        cfg.SoftLimitBytes,
		hardLimit:        cfg.HardLimitBytes,
		perSpanOverhead:  cfg.PerSpanOverheadBytes,
		perTraceOverhead: cfg.PerTraceOverheadBytes,
		metrics:          m,
	}
}

func (l *Limiter) SpanBytes(span *tracepb.Span) int64 {
	if span == nil {
		return l.perSpanOverhead
	}
	return int64(proto.Size(span)) + l.perSpanOverhead
}

func (l *Limiter) TraceOverhead() int64 {
	return l.perTraceOverhead
}

func (l *Limiter) SoftLimit() int64 {
	return l.softLimit
}

func (l *Limiter) HardLimit() int64 {
	return l.hardLimit
}

func (l *Limiter) CurrentBytes() int64 {
	return l.current.Load()
}

func (l *Limiter) State() WatermarkState {
	cur := l.current.Load()
	switch {
	case cur >= l.hardLimit:
		return WatermarkHardExceeded
	case cur >= l.softLimit:
		return WatermarkSoftExceeded
	default:
		return WatermarkOK
	}
}

func (l *Limiter) Reserve(n int64) WatermarkState {
	if n <= 0 {
		return l.State()
	}
	for {
		cur := l.current.Load()
		next := cur + n
		if next > l.hardLimit {
			if l.metrics != nil {
				l.metrics.WatermarkTransitions.WithLabelValues("hard_rejected").Inc()
			}
			return WatermarkHardExceeded
		}
		if l.current.CompareAndSwap(cur, next) {
			if l.metrics != nil {
				l.metrics.ActiveBufferedBytes.Add(float64(n))
			}
			if next >= l.softLimit {
				if cur < l.softLimit && l.metrics != nil {
					l.metrics.WatermarkTransitions.WithLabelValues("soft_exceeded").Inc()
				}
				return WatermarkSoftExceeded
			}
			return WatermarkOK
		}
	}
}

func (l *Limiter) Release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := l.current.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if l.current.CompareAndSwap(cur, next) {
			delta := cur - next
			if delta > 0 && l.metrics != nil {
				l.metrics.ActiveBufferedBytes.Sub(float64(delta))
			}
			return
		}
	}
}
