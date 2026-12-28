package main

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/store"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type stalledCollector struct {
	collectortracepb.UnimplementedTraceServiceServer
	unblock chan struct{}
}

func (s *stalledCollector) Export(ctx context.Context, _ *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	select {
	case <-ctx.Done():
		return nil, status.Error(codes.DeadlineExceeded, "downstream stalled")
	case <-s.unblock:
		return nil, status.Error(codes.Unavailable, "downstream unavailable")
	}
}

func makeHeavyBatch(seed uint64, tracesInBatch int) *collectortracepb.ExportTraceServiceRequest {
	payload := strings.Repeat("x", 1024)
	spans := make([]*tracepb.Span, 0, tracesInBatch)
	for i := range tracesInBatch {
		tid := make([]byte, 16)
		binary.LittleEndian.PutUint64(tid[:8], seed)
		binary.LittleEndian.PutUint64(tid[8:], uint64(i+1))
		spans = append(spans, &tracepb.Span{
			TraceId:           tid,
			SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, byte(i)},
			Name:              "llm.inference",
			StartTimeUnixNano: 1_000_000_000,
			EndTimeUnixNano:   1_900_000_000,
			Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR},
			Attributes: []*commonpb.KeyValue{
				{
					Key:   "gen_ai.prompt.payload",
					Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: payload}},
				},
			},
		})
	}
	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				ScopeSpans: []*tracepb.ScopeSpans{
					{Spans: spans},
				},
			},
		},
	}
}

func TestChaosMemoryCeilingAndDownstreamStallSurvival(t *testing.T) {
	unblock := make(chan struct{})
	stalled := &stalledCollector{unblock: unblock}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stalled collector: %v", err)
	}
	downSrv := grpc.NewServer()
	collectortracepb.RegisterTraceServiceServer(downSrv, stalled)
	downDone := make(chan struct{})
	go func() {
		defer close(downDone)
		_ = downSrv.Serve(ln)
	}()
	defer func() {
		close(unblock)
		downSrv.GracefulStop()
		<-downDone
	}()

	snapDir := t.TempDir()
	const hardCap int64 = 512 * 1024

	cfg := config.Default()
	cfg.Server.GRPCAddr = "127.0.0.1:0"
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.AdminAddr = "127.0.0.1:0"
	cfg.Store.NumShards = 64
	cfg.Store.DecisionWait = 30 * time.Second
	cfg.Store.TickInterval = 100 * time.Millisecond
	cfg.Memory.SoftLimitBytes = 256 * 1024
	cfg.Memory.HardLimitBytes = hardCap
	cfg.Exporter.Endpoint = ln.Addr().String()
	cfg.Exporter.QueueSize = 16
	cfg.Exporter.MaxBatchSize = 8
	cfg.Exporter.FlushInterval = 50 * time.Millisecond
	cfg.Exporter.ExportTimeout = 100 * time.Millisecond
	cfg.Exporter.MaxRetries = 0
	cfg.FlightRecorder = config.FlightRecorderConfig{
		Enabled:   true,
		MinAge:    time.Second,
		MaxBytes:  1024 * 1024,
		OutputDir: snapDir,
		Cooldown:  time.Minute,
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
	client := collectortracepb.NewTraceServiceClient(conn)

	var (
		peakBytes  atomic.Int64
		okRPCs     atomic.Int64
		shedRPCs   atomic.Int64
		otherErrs  atomic.Int64
		stopSample = make(chan struct{})
		sampleDone = make(chan struct{})
	)

	go func() {
		defer close(sampleDone)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			cur := app.BufferedBytes()
			for {
				prev := peakBytes.Load()
				if cur <= prev || peakBytes.CompareAndSwap(prev, cur) {
					break
				}
			}
			select {
			case <-stopSample:
				return
			case <-ticker.C:
			}
		}
	}()

	const (
		producers      = 16
		batchesPerProd = 40
		tracesPerBatch = 8
	)

	var wg sync.WaitGroup
	wg.Add(producers)
	for p := range producers {
		go func(worker int) {
			defer wg.Done()
			for i := range batchesPerProd {
				seed := uint64(worker*1000 + i + 1)
				req := makeHeavyBatch(seed, tracesPerBatch)
				rpcCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := client.Export(rpcCtx, req)
				cancel()
				if err == nil {
					okRPCs.Add(1)
					continue
				}
				if status.Code(err) == codes.ResourceExhausted {
					shedRPCs.Add(1)
				} else {
					otherErrs.Add(1)
				}
			}
		}(p)
	}
	wg.Wait()

	close(stopSample)
	<-sampleDone
	_ = conn.Close()

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if peak := peakBytes.Load(); peak > hardCap {
		t.Fatalf("buffered bytes exceeded hard cap: peak=%d cap=%d", peak, hardCap)
	}
	if shedRPCs.Load() == 0 {
		t.Fatal("expected excess RPCs to be shed with codes.ResourceExhausted")
	}
	if otherErrs.Load() != 0 {
		t.Fatalf("expected 0 unexpected RPC errors, got %d", otherErrs.Load())
	}
	if app.BufferedBytes() != 0 {
		t.Fatalf("expected 0 buffered bytes after shutdown, got %d", app.BufferedBytes())
	}

	entries, err := os.ReadDir(snapDir)
	if err != nil {
		t.Fatalf("read flight snapshot dir: %v", err)
	}
	snapFiles := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "flight-") && strings.HasSuffix(e.Name(), ".trace") {
			info, statErr := os.Stat(filepath.Join(snapDir, e.Name()))
			if statErr == nil && info.Size() > 0 {
				snapFiles++
			}
		}
	}
	if snapFiles == 0 {
		t.Fatal("expected FlightRecorder overload snapshot file to be created")
	}

	t.Logf("chaos_proof hard_cap=%d peak_buffered=%d ok_rpcs=%d resource_exhausted=%d flight_snapshots=%d",
		hardCap, peakBytes.Load(), okRPCs.Load(), shedRPCs.Load(), snapFiles)
}

func TestMutationWithoutLimiterTriggersUnboundedGrowth(t *testing.T) {
	const hardCap int64 = 512 * 1024
	costMeasurer := memory.NewLimiter(config.MemoryConfig{
		SoftLimitBytes:        256 * 1024,
		HardLimitBytes:        hardCap,
		PerSpanOverheadBytes:  128,
		PerTraceOverheadBytes: 256,
	}, nil)

	unlimitedStore := store.NewShardedStore(config.StoreConfig{
		NumShards:            64,
		DecisionWait:         30 * time.Second,
		TickInterval:         100 * time.Millisecond,
		InitialSpansPerTrace: 4,
	}, nil, nil)

	now := time.Now()
	var totalBytes int64
	for b := range 200 {
		req := makeHeavyBatch(uint64(b+1), 8)
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					id, err := store.ParseTraceID(sp.GetTraceId())
					if err != nil {
						t.Fatalf("parse trace id: %v", err)
					}
					spanBytes := costMeasurer.SpanBytes(sp)
					res, err := unlimitedStore.AddSpan(id, store.SpanRecord{
						Span:  sp,
						Bytes: spanBytes,
					}, now)
					if err != nil {
						t.Fatalf("unexpected error without limiter: %v", err)
					}
					totalBytes += spanBytes
					if res.NewTrace {
						totalBytes += costMeasurer.TraceOverhead()
					}
				}
			}
		}
	}

	if totalBytes <= hardCap*2 {
		t.Fatalf("expected unbounded growth exceeding 2x hard cap without limiter, got %d <= %d", totalBytes, hardCap*2)
	}
	t.Logf("mutation_proof hard_cap=%d unbounded_bytes_without_limiter=%d ratio=%.2fx traces=%d",
		hardCap, totalBytes, float64(totalBytes)/float64(hardCap), unlimitedStore.ActiveTraces())
}
