package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type loadConfig struct {
	endpoint      string
	duration      time.Duration
	workers       int
	rps           int
	spansPerTrace int
	errorRate     float64
	slowRate      float64
	genAIRate     float64
	lateRate      float64
	lateDelay     time.Duration
	serviceName   string
}

type summary struct {
	Endpoint          string  `json:"endpoint"`
	DurationSeconds   float64 `json:"duration_seconds"`
	TracesSent        int64   `json:"traces_sent"`
	SpansSent         int64   `json:"spans_sent"`
	LateSpansSent     int64   `json:"late_spans_sent"`
	RPCOK             int64   `json:"rpc_ok"`
	ResourceExhausted int64   `json:"rpc_resource_exhausted"`
	OtherErrors       int64   `json:"rpc_other_errors"`
	EffectiveTracesPS float64 `json:"effective_traces_per_sec"`
}

type stats struct {
	tracesSent        atomic.Int64
	spansSent         atomic.Int64
	lateSpansSent     atomic.Int64
	rpcOK             atomic.Int64
	resourceExhausted atomic.Int64
	otherErrors       atomic.Int64
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "loadgen error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg loadConfig
	flag.StringVar(&cfg.endpoint, "endpoint", "127.0.0.1:4317", "target OTLP/gRPC endpoint")
	flag.DurationVar(&cfg.duration, "duration", 10*time.Second, "load generation duration")
	flag.IntVar(&cfg.workers, "workers", 16, "concurrent gRPC producer workers")
	flag.IntVar(&cfg.rps, "rps", 500, "target traces per second (0 for unthrottled burst)")
	flag.IntVar(&cfg.spansPerTrace, "spans-per-trace", 4, "spans per generated trace")
	flag.Float64Var(&cfg.errorRate, "error-rate", 0.05, "fraction of traces with error status")
	flag.Float64Var(&cfg.slowRate, "slow-rate", 0.05, "fraction of traces with >500ms tail latency")
	flag.Float64Var(&cfg.genAIRate, "genai-rate", 0.10, "fraction of traces with gen_ai.* attributes")
	flag.Float64Var(&cfg.lateRate, "late-rate", 0.05, "fraction of traces emitting a delayed child span")
	flag.DurationVar(&cfg.lateDelay, "late-delay", 6*time.Second, "delay before sending late child span")
	flag.StringVar(&cfg.serviceName, "service", "aegisfast-gateway", "service.name resource attribute")
	flag.Parse()

	if cfg.workers <= 0 {
		cfg.workers = 1
	}
	if cfg.spansPerTrace <= 0 {
		cfg.spansPerTrace = 1
	}

	conn, err := grpc.NewClient(cfg.endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial %q: %w", cfg.endpoint, err)
	}
	defer func() { _ = conn.Close() }()
	client := collectortracepb.NewTraceServiceClient(conn)

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ctx, cancel := context.WithTimeout(sigCtx, cfg.duration)
	defer cancel()

	var st stats
	var lateWG sync.WaitGroup
	var wg sync.WaitGroup
	start := time.Now()

	var interval time.Duration
	if cfg.rps > 0 {
		perWorkerRPS := float64(cfg.rps) / float64(cfg.workers)
		if perWorkerRPS > 0 {
			interval = time.Duration(float64(time.Second) / perWorkerRPS)
		}
	}

	wg.Add(cfg.workers)
	for w := range cfg.workers {
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(workerID+1)*7919))
			var ticker *time.Ticker
			if interval > 0 {
				ticker = time.NewTicker(interval)
				defer ticker.Stop()
			}

			for {
				if ctx.Err() != nil {
					return
				}
				if ticker != nil {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
					}
				}

				traceID := randomTraceID(rng)
				req := buildTraceRequest(traceID, cfg, rng)
				rpcCtx, rpcCancel := context.WithTimeout(ctx, 2*time.Second)
				_, err := client.Export(rpcCtx, req)
				rpcCancel()

				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if status.Code(err) == codes.ResourceExhausted {
						st.resourceExhausted.Add(1)
					} else {
						st.otherErrors.Add(1)
					}
					continue
				}

				st.rpcOK.Add(1)
				st.tracesSent.Add(1)
				st.spansSent.Add(int64(cfg.spansPerTrace))

				if cfg.lateRate > 0 && rng.Float64() < cfg.lateRate {
					lateSpanID := randomSpanID(rng)
					lateWG.Add(1)
					go func(tid, sid []byte) {
						defer lateWG.Done()
						timer := time.NewTimer(cfg.lateDelay)
						defer timer.Stop()
						select {
						case <-sigCtx.Done():
							return
						case <-timer.C:
						}
						lateReq := buildSingleSpanRequest(tid, sid, cfg.serviceName, "late.async.callback")
						lCtx, lCancel := context.WithTimeout(sigCtx, 2*time.Second)
						_, lErr := client.Export(lCtx, lateReq)
						lCancel()
						if lErr == nil {
							st.lateSpansSent.Add(1)
						}
					}(append([]byte(nil), traceID...), lateSpanID)
				}
			}
		}(w)
	}

	wg.Wait()
	if cfg.lateRate > 0 {
		waitCh := make(chan struct{})
		go func() {
			lateWG.Wait()
			close(waitCh)
		}()
		select {
		case <-waitCh:
		case <-time.After(cfg.lateDelay + time.Second):
		case <-sigCtx.Done():
		}
	}

	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		elapsed = 0.001
	}

	out := summary{
		Endpoint:          cfg.endpoint,
		DurationSeconds:   elapsed,
		TracesSent:        st.tracesSent.Load(),
		SpansSent:         st.spansSent.Load(),
		LateSpansSent:     st.lateSpansSent.Load(),
		RPCOK:             st.rpcOK.Load(),
		ResourceExhausted: st.resourceExhausted.Load(),
		OtherErrors:       st.otherErrors.Load(),
		EffectiveTracesPS: float64(st.tracesSent.Load()) / elapsed,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func randomTraceID(rng *rand.Rand) []byte {
	id := make([]byte, 16)
	binary.LittleEndian.PutUint64(id[:8], rng.Uint64())
	binary.LittleEndian.PutUint64(id[8:], rng.Uint64())
	return id
}

func randomSpanID(rng *rand.Rand) []byte {
	id := make([]byte, 8)
	binary.LittleEndian.PutUint64(id, rng.Uint64())
	return id
}

func buildTraceRequest(traceID []byte, cfg loadConfig, rng *rand.Rand) *collectortracepb.ExportTraceServiceRequest {
	isErr := rng.Float64() < cfg.errorRate
	isSlow := rng.Float64() < cfg.slowRate
	isGenAI := rng.Float64() < cfg.genAIRate

	now := uint64(time.Now().UnixNano())
	totalDur := uint64(20+rng.IntN(80)) * uint64(time.Millisecond)
	if isSlow {
		totalDur = uint64(600+rng.IntN(900)) * uint64(time.Millisecond)
	}

	rootID := randomSpanID(rng)
	spans := make([]*tracepb.Span, 0, cfg.spansPerTrace)
	for i := range cfg.spansPerTrace {
		spanID := rootID
		var parentID []byte
		name := "POST /v1/chat/completions"
		if i > 0 {
			spanID = randomSpanID(rng)
			parentID = rootID
			name = fmt.Sprintf("downstream.step.%d", i)
		}

		statusCode := tracepb.Status_STATUS_CODE_OK
		if isErr && i == cfg.spansPerTrace-1 {
			statusCode = tracepb.Status_STATUS_CODE_ERROR
		}

		var attrs []*commonpb.KeyValue
		attrs = append(attrs, &commonpb.KeyValue{
			Key:   "http.method",
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "POST"}},
		})
		if isGenAI && i == 0 {
			attrs = append(attrs,
				&commonpb.KeyValue{
					Key:   "gen_ai.system",
					Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "openai"}},
				},
				&commonpb.KeyValue{
					Key:   "gen_ai.usage.output_tokens",
					Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(1200 + rng.IntN(2000))}},
				},
			)
		}

		spanStart := now + uint64(i)*uint64(time.Millisecond)
		spanEnd := now + totalDur
		spans = append(spans, &tracepb.Span{
			TraceId:           traceID,
			SpanId:            spanID,
			ParentSpanId:      parentID,
			Name:              name,
			StartTimeUnixNano: spanStart,
			EndTimeUnixNano:   spanEnd,
			Status:            &tracepb.Status{Code: statusCode},
			Attributes:        attrs,
		})
	}

	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{
							Key:   "service.name",
							Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: cfg.serviceName}},
						},
					},
				},
				ScopeSpans: []*tracepb.ScopeSpans{
					{
						Scope: &commonpb.InstrumentationScope{Name: "tailsieve.loadgen"},
						Spans: spans,
					},
				},
			},
		},
	}
}

func buildSingleSpanRequest(traceID, spanID []byte, serviceName, spanName string) *collectortracepb.ExportTraceServiceRequest {
	now := uint64(time.Now().UnixNano())
	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{
							Key:   "service.name",
							Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: serviceName}},
						},
					},
				},
				ScopeSpans: []*tracepb.ScopeSpans{
					{
						Scope: &commonpb.InstrumentationScope{Name: "tailsieve.loadgen"},
						Spans: []*tracepb.Span{
							{
								TraceId:           traceID,
								SpanId:            spanID,
								Name:              spanName,
								StartTimeUnixNano: now,
								EndTimeUnixNano:   now + uint64(5*time.Millisecond),
								Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
							},
						},
					},
				},
			},
		},
	}
}
