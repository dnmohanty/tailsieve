package exporter

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubTraceClient struct {
	failFirst atomic.Int64
	attempts  atomic.Int64
	mu        sync.Mutex
	spans     int
	batches   int
}

func (s *stubTraceClient) Export(_ context.Context, req *collectortracepb.ExportTraceServiceRequest, _ ...grpc.CallOption) (*collectortracepb.ExportTraceServiceResponse, error) {
	s.attempts.Add(1)
	if s.failFirst.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "temporary outage")
	}
	count := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			count += len(ss.GetSpans())
		}
	}
	s.mu.Lock()
	s.batches++
	s.spans += count
	s.mu.Unlock()
	return &collectortracepb.ExportTraceServiceResponse{}, nil
}

func (s *stubTraceClient) snapshot() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.batches, s.spans
}

func TestSynctestExporterFlushIntervalAndRetryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &stubTraceClient{}
		client.failFirst.Store(2)

		m := metrics.New()
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		exp := NewWithClient(config.ExporterConfig{
			QueueSize:      32,
			MaxBatchSize:   10,
			FlushInterval:  2 * time.Second,
			ExportTimeout:  5 * time.Second,
			MaxRetries:     3,
			InitialBackoff: 1 * time.Second,
			MaxBackoff:     5 * time.Second,
		}, client, m, logger)

		synctest.Wait()

		if !exp.EnqueueSpan(makeRecord(1, nil)) {
			t.Fatal("expected enqueue 1 to succeed")
		}
		if !exp.EnqueueSpan(makeRecord(2, nil)) {
			t.Fatal("expected enqueue 2 to succeed")
		}

		time.Sleep(1900 * time.Millisecond)
		synctest.Wait()
		if got := client.attempts.Load(); got != 0 {
			t.Fatalf("expected 0 export attempts before flush interval, got %d", got)
		}

		time.Sleep(6 * time.Second)
		synctest.Wait()

		batches, spans := client.snapshot()
		if batches != 1 || spans != 2 {
			t.Fatalf("expected 1 batch with 2 spans after virtual-clock retries, got batches=%d spans=%d attempts=%d", batches, spans, client.attempts.Load())
		}
		if got := client.attempts.Load(); got != 3 {
			t.Fatalf("expected 3 total attempts (2 retries + 1 success), got %d", got)
		}

		if err := exp.Close(context.Background()); err != nil {
			t.Fatalf("close exporter: %v", err)
		}
	})
}
