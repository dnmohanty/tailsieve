package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	"github.com/dnmohanty/tailsieve/internal/store"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func makeOTLPRequest(traceByte byte, validID bool) *collectortracepb.ExportTraceServiceRequest {
	tid := make([]byte, 16)
	tid[0] = traceByte
	tid[15] = 1
	if !validID {
		tid = []byte{1, 2, 3}
	}
	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				ScopeSpans: []*tracepb.ScopeSpans{
					{
						Spans: []*tracepb.Span{
							{
								TraceId:           tid,
								SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
								Name:              "api.request",
								StartTimeUnixNano: 1000,
								EndTimeUnixNano:   2000,
							},
						},
					},
				},
			},
		},
	}
}

func TestGRPCAndHTTPIngestWithHardLimitShedding(t *testing.T) {
	m := metrics.New()
	lim := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        500,
		HardLimitBytes:        900,
		PerSpanOverheadBytes:  100,
		PerTraceOverheadBytes: 150,
	}, m)
	st := store.NewShardedStore(config.StoreConfig{
		NumShards:            16,
		DecisionWait:         time.Second,
		TickInterval:         100 * time.Millisecond,
		InitialSpansPerTrace: 4,
	}, lim, m)
	sched := store.NewScheduler(st, nil, nil, nil, m)

	var overloadTrips atomic.Int64
	pipe := NewPipeline(sched, m, func(string) {
		overloadTrips.Add(1)
	})

	grpcSrv := NewGRPCServer("127.0.0.1:0", 1024*1024, pipe)
	if err := grpcSrv.Start(); err != nil {
		t.Fatalf("start grpc server: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := grpcSrv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown grpc server: %v", err)
		}
	}()

	httpSrv := NewHTTPServer("127.0.0.1:0", 1024*1024, pipe)
	if err := httpSrv.Start(); err != nil {
		t.Fatalf("start http server: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown http server: %v", err)
		}
	}()

	conn, err := grpc.NewClient(grpcSrv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := collectortracepb.NewTraceServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.Export(ctx, makeOTLPRequest(1, true))
	if err != nil {
		t.Fatalf("grpc export 1: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedSpans() != 0 {
		t.Fatalf("expected 0 rejected spans, got %d", resp.GetPartialSuccess().GetRejectedSpans())
	}

	respInvalid, err := client.Export(ctx, makeOTLPRequest(99, false))
	if err != nil {
		t.Fatalf("grpc export invalid trace id: %v", err)
	}
	if respInvalid.GetPartialSuccess().GetRejectedSpans() != 1 {
		t.Fatalf("expected 1 rejected span for invalid trace id, got %d", respInvalid.GetPartialSuccess().GetRejectedSpans())
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()
	httpURL := "http://" + httpSrv.Addr() + "/v1/traces"

	raw, err := proto.Marshal(makeOTLPRequest(2, true))
	if err != nil {
		t.Fatalf("marshal otlp: %v", err)
	}
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(raw)
	_ = gw.Close()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, httpURL, &gzBuf)
	if err != nil {
		t.Fatalf("new http req: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set("Content-Encoding", "gzip")
	httpResp, err := httpClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http export gzip: %v", err)
	}
	_, _ = io.Copy(io.Discard, httpResp.Body)
	_ = httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for gzip http export, got %d", httpResp.StatusCode)
	}

	_, err = client.Export(ctx, makeOTLPRequest(3, true))
	if err == nil || status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected codes.ResourceExhausted on hard limit, got %v", err)
	}

	raw4, err := proto.Marshal(makeOTLPRequest(4, true))
	if err != nil {
		t.Fatalf("marshal otlp 4: %v", err)
	}
	httpReq4, err := http.NewRequestWithContext(ctx, http.MethodPost, httpURL, bytes.NewReader(raw4))
	if err != nil {
		t.Fatalf("new http req 4: %v", err)
	}
	httpReq4.Header.Set("Content-Type", "application/x-protobuf")
	httpResp4, err := httpClient.Do(httpReq4)
	if err != nil {
		t.Fatalf("http export hard limit: %v", err)
	}
	_, _ = io.Copy(io.Discard, httpResp4.Body)
	_ = httpResp4.Body.Close()
	if httpResp4.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests on hard limit, got %d", httpResp4.StatusCode)
	}

	if overloadTrips.Load() < 2 {
		t.Fatalf("expected at least 2 overload callbacks, got %d", overloadTrips.Load())
	}

	sched.DrainAndEvaluate(time.Now())
	if lim.CurrentBytes() != 0 {
		t.Fatalf("expected 0 buffered bytes after drain, got %d", lim.CurrentBytes())
	}
}
