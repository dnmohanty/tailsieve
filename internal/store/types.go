package store

import (
	"errors"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

var (
	ErrInvalidTraceID  = errors.New("trace id must be 16 bytes")
	ErrHardMemoryLimit = errors.New("hard memory limit reached")
)

type TraceID [16]byte

func ParseTraceID(raw []byte) (TraceID, error) {
	var id TraceID
	if len(raw) != 16 {
		return id, ErrInvalidTraceID
	}
	copy(id[:], raw)
	return id, nil
}

type Decision struct {
	Keep   bool
	Policy string
}

type TraceDecision struct {
	ID       TraceID
	Decision Decision
}

type Evaluator interface {
	Evaluate(td *TraceData) Decision
}

type SpanRecord struct {
	Span      *tracepb.Span
	Resource  *resourcepb.Resource
	Scope     *commonpb.InstrumentationScope
	SchemaURL string
	Bytes     int64
}

type TraceData struct {
	ID         TraceID
	Spans      []SpanRecord
	FirstSeen  time.Time
	MinStart   uint64
	MaxEnd     uint64
	HasError   bool
	TotalBytes int64
}

func (t *TraceData) Duration() time.Duration {
	if t.MaxEnd <= t.MinStart {
		return 0
	}
	return time.Duration(t.MaxEnd - t.MinStart)
}

func (t *TraceData) appendSpan(rec SpanRecord) {
	t.Spans = append(t.Spans, rec)
	t.TotalBytes += rec.Bytes
	if rec.Span == nil {
		return
	}
	start := rec.Span.GetStartTimeUnixNano()
	end := rec.Span.GetEndTimeUnixNano()
	if start > 0 && (t.MinStart == 0 || start < t.MinStart) {
		t.MinStart = start
	}
	if end > t.MaxEnd {
		t.MaxEnd = end
	}
	if rec.Span.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
		t.HasError = true
	}
}
