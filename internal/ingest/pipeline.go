package ingest

import (
	"errors"
	"time"

	"github.com/dnmohanty/tailsieve/internal/metrics"
	"github.com/dnmohanty/tailsieve/internal/store"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

type SpanSink interface {
	HandleSpan(id store.TraceID, rec store.SpanRecord, now time.Time) (store.IngestResult, error)
}

type ProcessResult struct {
	Accepted  int
	Rejected  int
	HardLimit bool
}

type Pipeline struct {
	sink        SpanSink
	metrics     *metrics.Metrics
	onHardLimit func(reason string)
	nowFn       func() time.Time
}

func NewPipeline(sink SpanSink, m *metrics.Metrics, onHardLimit func(reason string)) *Pipeline {
	return &Pipeline{
		sink:        sink,
		metrics:     m,
		onHardLimit: onHardLimit,
		nowFn:       time.Now,
	}
}

func (p *Pipeline) Process(req *collectortracepb.ExportTraceServiceRequest) ProcessResult {
	if req == nil {
		return ProcessResult{}
	}
	now := p.nowFn()
	var res ProcessResult

	for _, rs := range req.GetResourceSpans() {
		resource := rs.GetResource()
		schemaURL := rs.GetSchemaUrl()
		for _, ss := range rs.GetScopeSpans() {
			scope := ss.GetScope()
			scopeSchema := ss.GetSchemaUrl()
			if scopeSchema == "" {
				scopeSchema = schemaURL
			}
			for _, sp := range ss.GetSpans() {
				id, err := store.ParseTraceID(sp.GetTraceId())
				if err != nil {
					res.Rejected++
					if p.metrics != nil {
						p.metrics.DroppedSpans.WithLabelValues("invalid_trace_id").Inc()
					}
					continue
				}
				rec := store.SpanRecord{
					Span:      sp,
					Resource:  resource,
					Scope:     scope,
					SchemaURL: scopeSchema,
				}
				_, err = p.sink.HandleSpan(id, rec, now)
				if err != nil {
					res.Rejected++
					if errors.Is(err, store.ErrHardMemoryLimit) {
						res.HardLimit = true
						if p.onHardLimit != nil {
							p.onHardLimit("hard_limit")
						}
						return res
					}
					continue
				}
				res.Accepted++
			}
		}
	}

	return res
}
