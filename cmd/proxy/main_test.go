package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type sinkCollector struct {
	collectortracepb.UnimplementedTraceServiceServer
	mu    sync.Mutex
	spans map[string]int
}

func newSinkCollector() *sinkCollector {
	return &sinkCollector{spans: make(map[string]int)}
}

func (s *sinkCollector) Export(_ context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				s.spans[sp.GetName()]++
			}
		}
	}
	return &collectortracepb.ExportTraceServiceResponse{}, nil
}

func (s *sinkCollector) count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spans[name]
}

func makeSpanReq(idByte byte, name string, start, end uint64, isErr bool, tokenCount int64) *collectortracepb.ExportTraceServiceRequest {
	tid := make([]byte, 16)
	tid[0] = idByte
	tid[15] = idByte
	code := tracepb.Status_STATUS_CODE_OK
	if isErr {
		code = tracepb.Status_STATUS_CODE_ERROR
	}
	var attrs []*commonpb.KeyValue
	if tokenCount > 0 {
		attrs = append(attrs, &commonpb.KeyValue{
			Key:   "gen_ai.usage.output_tokens",
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: tokenCount}},
		})
	}
	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				ScopeSpans: []*tracepb.ScopeSpans{
					{
						Spans: []*tracepb.Span{
							{
								TraceId:           tid,
								SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, idByte},
								Name:              name,
								StartTimeUnixNano: start,
								EndTimeUnixNano:   end,
								Status:            &tracepb.Status{Code: code},
								Attributes:        attrs,
							},
						},
					},
				},
			},
		},
	}
}

func TestAppEndToEndGracefulShutdownDrainAndZeroLeaks(t *testing.T) {
	sink := newSinkCollector()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen sink: %v", err)
	}
	sinkSrv := grpc.NewServer()
	collectortracepb.RegisterTraceServiceServer(sinkSrv, sink)
	sinkDone := make(chan struct{})
	go func() {
		defer close(sinkDone)
		_ = sinkSrv.Serve(ln)
	}()
	defer func() {
		sinkSrv.GracefulStop()
		<-sinkDone
	}()

	cfg := config.Default()
	cfg.Server.GRPCAddr = "127.0.0.1:0"
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.AdminAddr = "127.0.0.1:0"
	cfg.Store.DecisionWait = 10 * time.Second
	cfg.Store.TickInterval = 50 * time.Millisecond
	cfg.Exporter.Endpoint = ln.Addr().String()
	cfg.Exporter.FlushInterval = 25 * time.Millisecond
	cfg.FlightRecorder.Enabled = false
	cfg.Policies = []config.PolicyConfig{
		{Name: "errors", Type: "error"},
		{Name: "slow", Type: "latency", MinLatency: 500 * time.Millisecond},
		{Name: "llm-tokens", Type: "attribute", Key: "gen_ai.usage.output_tokens", Operator: "gt", Value: 1000},
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	app, err := NewApp(cfg, logger)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	if err := app.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	conn, err := grpc.NewClient(app.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := collectortracepb.NewTraceServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.Export(ctx, makeSpanReq(1, "err-span", 1_000_000_000, 1_100_000_000, true, 0)); err != nil {
		t.Fatalf("export err-span: %v", err)
	}
	if _, err := client.Export(ctx, makeSpanReq(2, "slow-span", 1_000_000_000, 1_800_000_000, false, 0)); err != nil {
		t.Fatalf("export slow-span: %v", err)
	}
	if _, err := client.Export(ctx, makeSpanReq(3, "drop-span", 1_000_000_000, 1_050_000_000, false, 100)); err != nil {
		t.Fatalf("export drop-span: %v", err)
	}

	rawHTTP, err := proto.Marshal(makeSpanReq(4, "llm-http-span", 1_000_000_000, 1_050_000_000, false, 2048))
	if err != nil {
		t.Fatalf("marshal http span: %v", err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+app.HTTPAddr()+"/v1/traces", bytes.NewReader(rawHTTP))
	if err != nil {
		t.Fatalf("new http req: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpResp, err := httpClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http export: %v", err)
	}
	_, _ = io.Copy(io.Discard, httpResp.Body)
	_ = httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from HTTP ingest, got %d", httpResp.StatusCode)
	}

	_ = conn.Close()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	if err := app.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if app.BufferedBytes() != 0 {
		t.Fatalf("expected 0 buffered bytes after shutdown drain, got %d", app.BufferedBytes())
	}
	if sink.count("err-span") != 1 || sink.count("slow-span") != 1 || sink.count("llm-http-span") != 1 {
		t.Fatalf("expected all 3 kept traces drained and exported, got err=%d slow=%d llm=%d",
			sink.count("err-span"), sink.count("slow-span"), sink.count("llm-http-span"))
	}
	if sink.count("drop-span") != 0 {
		t.Fatalf("expected drop-span to be filtered out, got %d", sink.count("drop-span"))
	}
}
