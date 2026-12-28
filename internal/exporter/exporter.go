package exporter

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	"github.com/dnmohanty/tailsieve/internal/store"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type queueItem struct {
	spans  []store.SpanRecord
	traces int
}

type Exporter struct {
	cfg     config.ExporterConfig
	client  collectortracepb.TraceServiceClient
	conn    *grpc.ClientConn
	metrics *metrics.Metrics
	logger  *slog.Logger

	mu      sync.RWMutex
	closed  bool
	queue   chan queueItem
	doneCh  chan struct{}
	cancel  context.CancelFunc
	workCtx context.Context
}

func New(cfg config.ExporterConfig, m *metrics.Metrics, logger *slog.Logger) (*Exporter, error) {
	var creds credentials.TransportCredentials
	if cfg.Insecure {
		creds = insecure.NewCredentials()
	} else {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	conn, err := grpc.NewClient(cfg.Endpoint, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("create exporter grpc client: %w", err)
	}
	exp := NewWithClient(cfg, collectortracepb.NewTraceServiceClient(conn), m, logger)
	exp.conn = conn
	return exp, nil
}

func NewWithClient(cfg config.ExporterConfig, client collectortracepb.TraceServiceClient, m *metrics.Metrics, logger *slog.Logger) *Exporter {
	if logger == nil {
		logger = slog.Default()
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = 1024
	}
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = 512
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 200 * time.Millisecond
	}
	if cfg.ExportTimeout <= 0 {
		cfg.ExportTimeout = 5 * time.Second
	}
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = 50 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		cfg.MaxBackoff = cfg.InitialBackoff
	}

	ctx, cancel := context.WithCancel(context.Background())
	e := &Exporter{
		cfg:     cfg,
		client:  client,
		metrics: m,
		logger:  logger,
		queue:   make(chan queueItem, queueSize),
		doneCh:  make(chan struct{}),
		cancel:  cancel,
		workCtx: ctx,
	}
	go e.run()
	return e
}

func (e *Exporter) EnqueueTrace(td *store.TraceData) bool {
	if td == nil || len(td.Spans) == 0 {
		return true
	}
	return e.enqueue(queueItem{spans: td.Spans, traces: 1})
}

func (e *Exporter) EnqueueSpan(rec store.SpanRecord) bool {
	if rec.Span == nil {
		return true
	}
	return e.enqueue(queueItem{spans: []store.SpanRecord{rec}, traces: 0})
}

func (e *Exporter) enqueue(item queueItem) bool {
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		e.recordDrop(item)
		return false
	}
	select {
	case e.queue <- item:
		qlen := len(e.queue)
		e.mu.RUnlock()
		if e.metrics != nil {
			e.metrics.ExporterQueueLength.Set(float64(qlen))
		}
		return true
	default:
		e.mu.RUnlock()
		e.recordDrop(item)
		return false
	}
}

func (e *Exporter) recordDrop(item queueItem) {
	if e.metrics == nil {
		return
	}
	if item.traces > 0 {
		e.metrics.DroppedTraces.WithLabelValues("exporter_full").Add(float64(item.traces))
	}
	if len(item.spans) > 0 {
		e.metrics.DroppedSpans.WithLabelValues("exporter_full").Add(float64(len(item.spans)))
	}
}

func (e *Exporter) Close(ctx context.Context) error {
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.queue)
	}
	e.mu.Unlock()

	var waitErr error
	select {
	case <-e.doneCh:
	case <-ctx.Done():
		e.cancel()
		<-e.doneCh
		waitErr = ctx.Err()
	}

	e.cancel()
	if e.conn != nil {
		if err := e.conn.Close(); err != nil && waitErr == nil {
			waitErr = err
		}
	}
	return waitErr
}

func (e *Exporter) run() {
	defer close(e.doneCh)
	ticker := time.NewTicker(e.cfg.FlushInterval)
	defer ticker.Stop()

	batch := make([]store.SpanRecord, 0, e.cfg.MaxBatchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		req := buildExportRequest(batch)
		batch = batch[:0]
		e.sendWithRetry(req)
	}

	for {
		select {
		case item, ok := <-e.queue:
			if !ok {
				flush()
				if e.metrics != nil {
					e.metrics.ExporterQueueLength.Set(0)
				}
				return
			}
			if e.metrics != nil {
				e.metrics.ExporterQueueLength.Set(float64(len(e.queue)))
			}
			batch = append(batch, item.spans...)
			for len(batch) >= e.cfg.MaxBatchSize {
				chunk := batch[:e.cfg.MaxBatchSize]
				req := buildExportRequest(chunk)
				remaining := copy(batch, batch[e.cfg.MaxBatchSize:])
				batch = batch[:remaining]
				e.sendWithRetry(req)
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (e *Exporter) sendWithRetry(req *collectortracepb.ExportTraceServiceRequest) {
	attempts := e.cfg.MaxRetries + 1
	for attempt := range attempts {
		callCtx, cancel := context.WithTimeout(e.workCtx, e.cfg.ExportTimeout)
		_, err := e.client.Export(callCtx, req)
		cancel()
		if err == nil {
			if e.metrics != nil {
				e.metrics.ExporterBatches.WithLabelValues("ok").Inc()
			}
			return
		}

		if attempt == attempts-1 || !isRetryable(err) {
			if e.metrics != nil {
				e.metrics.ExporterBatches.WithLabelValues("error").Inc()
			}
			e.logger.Warn("exporter batch failed", "error", err, "attempt", attempt+1)
			return
		}

		if e.metrics != nil {
			e.metrics.ExporterRetries.Inc()
		}
		delay := e.backoffDelay(attempt)
		timer := time.NewTimer(delay)
		select {
		case <-e.workCtx.Done():
			timer.Stop()
			if e.metrics != nil {
				e.metrics.ExporterBatches.WithLabelValues("error").Inc()
			}
			return
		case <-timer.C:
		}
	}
}

func (e *Exporter) backoffDelay(attempt int) time.Duration {
	shift := min(attempt, 10)
	base := e.cfg.InitialBackoff << shift
	if base > e.cfg.MaxBackoff || base <= 0 {
		base = e.cfg.MaxBackoff
	}
	half := base / 2
	if half <= 0 {
		return base
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func isRetryable(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Internal:
		return true
	default:
		return false
	}
}

type resourceKey struct {
	res       *resourcepb.Resource
	schemaURL string
}

type scopeKey struct {
	resKey resourceKey
	scope  *commonpb.InstrumentationScope
}

func buildExportRequest(records []store.SpanRecord) *collectortracepb.ExportTraceServiceRequest {
	resMap := make(map[resourceKey]*tracepb.ResourceSpans)
	scopeMap := make(map[scopeKey]*tracepb.ScopeSpans)
	resList := make([]*tracepb.ResourceSpans, 0, 4)

	for i := range records {
		rec := &records[i]
		if rec.Span == nil {
			continue
		}
		rk := resourceKey{res: rec.Resource, schemaURL: rec.SchemaURL}
		rs, ok := resMap[rk]
		if !ok {
			rs = &tracepb.ResourceSpans{
				Resource:  rec.Resource,
				SchemaUrl: rec.SchemaURL,
			}
			resMap[rk] = rs
			resList = append(resList, rs)
		}
		sk := scopeKey{resKey: rk, scope: rec.Scope}
		ss, ok := scopeMap[sk]
		if !ok {
			ss = &tracepb.ScopeSpans{
				Scope: rec.Scope,
			}
			scopeMap[sk] = ss
			rs.ScopeSpans = append(rs.ScopeSpans, ss)
		}
		ss.Spans = append(ss.Spans, rec.Span)
	}

	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: resList,
	}
}
