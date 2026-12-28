package exporter

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	"github.com/dnmohanty/tailsieve/internal/store"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockCollector struct {
	collectortracepb.UnimplementedTraceServiceServer
	failFirst atomic.Int64
	mu        sync.Mutex
	spans     []*tracepb.Span
	batches   int
	blockCh   chan struct{}
}

func (m *mockCollector) Export(ctx context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	if m.blockCh != nil {
		select {
		case <-m.blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.failFirst.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "transient downstream unavailable")
	}
	m.mu.Lock()
	m.batches++
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			m.spans = append(m.spans, ss.GetSpans()...)
		}
	}
	m.mu.Unlock()
	return &collectortracepb.ExportTraceServiceResponse{}, nil
}

func (m *mockCollector) countSpans() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.spans)
}

func startMockCollector(t *testing.T, mc *mockCollector) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock collector: %v", err)
	}
	srv := grpc.NewServer()
	collectortracepb.RegisterTraceServiceServer(srv, mc)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	return ln.Addr().String(), func() {
		srv.GracefulStop()
		<-done
	}
}

func makeRecord(idByte byte, res *resourcepb.Resource) store.SpanRecord {
	var id store.TraceID
	id[0] = idByte
	return store.SpanRecord{
		Resource: res,
		Scope:    &commonpb.InstrumentationScope{Name: "test"},
		Span: &tracepb.Span{
			TraceId: id[:],
			SpanId:  []byte{1, 2, 3, 4, 5, 6, 7, idByte},
			Name:    "op",
		},
	}
}

func TestExporterBatchingRetryAndDrain(t *testing.T) {
	mc := &mockCollector{}
	mc.failFirst.Store(2)
	addr, stopMock := startMockCollector(t, mc)
	defer stopMock()

	m := metrics.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exp, err := New(config.ExporterConfig{
		Endpoint:       addr,
		Insecure:       true,
		QueueSize:      64,
		MaxBatchSize:   3,
		FlushInterval:  50 * time.Millisecond,
		ExportTimeout:  2 * time.Second,
		MaxRetries:     3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
	}, m, logger)
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}

	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "aegisfast"}}},
		},
	}
	td := &store.TraceData{
		Spans: []store.SpanRecord{
			makeRecord(1, res),
			makeRecord(2, res),
			makeRecord(3, res),
		},
	}
	if !exp.EnqueueTrace(td) {
		t.Fatal("expected EnqueueTrace to succeed")
	}
	if !exp.EnqueueSpan(makeRecord(4, res)) {
		t.Fatal("expected EnqueueSpan to succeed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exp.Close(ctx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}

	if got := mc.countSpans(); got != 4 {
		t.Fatalf("expected 4 exported spans after retry and drain, got %d", got)
	}
}

func TestExporterDropsWhenQueueSaturated(t *testing.T) {
	blockCh := make(chan struct{})
	mc := &mockCollector{blockCh: blockCh}
	addr, stopMock := startMockCollector(t, mc)
	defer stopMock()

	m := metrics.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exp, err := New(config.ExporterConfig{
		Endpoint:       addr,
		Insecure:       true,
		QueueSize:      2,
		MaxBatchSize:   1,
		FlushInterval:  10 * time.Millisecond,
		ExportTimeout:  2 * time.Second,
		MaxRetries:     0,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, m, logger)
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}

	dropped := 0
	for i := range 20 {
		if !exp.EnqueueSpan(makeRecord(byte(i), nil)) {
			dropped++
		}
	}
	if dropped == 0 {
		t.Fatal("expected bounded queue to drop excess spans while downstream is blocked")
	}

	close(blockCh)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exp.Close(ctx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
}
