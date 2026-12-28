package policy

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/store"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestChainOrderingAndShortCircuit(t *testing.T) {
	chain, err := NewChain([]config.PolicyConfig{
		{Name: "errors", Type: "error"},
		{Name: "slow", Type: "latency", MinLatency: 500 * time.Millisecond},
		{Name: "llm-tokens", Type: "attribute", Key: "gen_ai.usage.output_tokens", Operator: "gt", Value: 1000},
		{Name: "openai", Type: "attribute", Key: "gen_ai.system", Operator: "eq", Value: "openai"},
	})
	if err != nil {
		t.Fatalf("NewChain: %v", err)
	}

	t.Run("error matches first even if also slow", func(t *testing.T) {
		td := &store.TraceData{
			HasError: true,
			MinStart: 1_000_000_000,
			MaxEnd:   3_000_000_000,
		}
		dec := chain.Evaluate(td)
		if !dec.Keep || dec.Policy != "errors" {
			t.Fatalf("expected keep by errors, got %+v", dec)
		}
	})

	t.Run("tail latency matches above threshold", func(t *testing.T) {
		td := &store.TraceData{
			MinStart: 1_000_000_000,
			MaxEnd:   1_600_000_000,
		}
		dec := chain.Evaluate(td)
		if !dec.Keep || dec.Policy != "slow" {
			t.Fatalf("expected keep by slow, got %+v", dec)
		}
	})

	t.Run("gen_ai output tokens attribute matches", func(t *testing.T) {
		td := &store.TraceData{
			Spans: []store.SpanRecord{
				{
					Span: &tracepb.Span{
						Attributes: []*commonpb.KeyValue{
							{
								Key:   "gen_ai.usage.output_tokens",
								Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 2048}},
							},
						},
					},
				},
			},
		}
		dec := chain.Evaluate(td)
		if !dec.Keep || dec.Policy != "llm-tokens" {
			t.Fatalf("expected keep by llm-tokens, got %+v", dec)
		}
	})

	t.Run("gen_ai system resource attribute matches", func(t *testing.T) {
		td := &store.TraceData{
			Spans: []store.SpanRecord{
				{
					Span: &tracepb.Span{Name: "chat.completions"},
					Resource: &resourcepb.Resource{
						Attributes: []*commonpb.KeyValue{
							{
								Key:   "gen_ai.system",
								Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "openai"}},
							},
						},
					},
				},
			},
		}
		dec := chain.Evaluate(td)
		if !dec.Keep || dec.Policy != "openai" {
			t.Fatalf("expected keep by openai, got %+v", dec)
		}
	})

	t.Run("non-matching trace drops", func(t *testing.T) {
		td := &store.TraceData{
			MinStart: 1_000_000_000,
			MaxEnd:   1_100_000_000,
			Spans: []store.SpanRecord{
				{
					Span: &tracepb.Span{
						Attributes: []*commonpb.KeyValue{
							{
								Key:   "gen_ai.usage.output_tokens",
								Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 200}},
							},
						},
					},
				},
			},
		}
		dec := chain.Evaluate(td)
		if dec.Keep {
			t.Fatalf("expected drop, got %+v", dec)
		}
	})
}

func TestAttributeOperators(t *testing.T) {
	chain, err := NewChain([]config.PolicyConfig{
		{Name: "has-debug", Type: "attribute", Key: "debug.flag", Operator: "exists"},
		{Name: "not-health", Type: "attribute", Key: "http.route", Operator: "neq", Value: "/healthz"},
		{Name: "is-cached", Type: "attribute", Key: "cache.hit", Operator: "eq", Value: true},
		{Name: "low-score", Type: "attribute", Key: "quality.score", Operator: "lte", Value: 0.5},
	})
	if err != nil {
		t.Fatalf("NewChain: %v", err)
	}

	td := &store.TraceData{
		Spans: []store.SpanRecord{
			{
				Span: &tracepb.Span{
					Attributes: []*commonpb.KeyValue{
						{Key: "http.route", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "/healthz"}}},
						{Key: "quality.score", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.42}}},
					},
				},
			},
		},
	}
	dec := chain.Evaluate(td)
	if !dec.Keep || dec.Policy != "low-score" {
		t.Fatalf("expected keep by low-score, got %+v", dec)
	}
}

func TestDeterministicProbabilisticSampling(t *testing.T) {
	chain, err := NewChain([]config.PolicyConfig{
		{Name: "sample-25", Type: "probabilistic", Percentage: 25},
	})
	if err != nil {
		t.Fatalf("NewChain: %v", err)
	}

	const total = 10000
	kept := 0
	for i := range total {
		var id store.TraceID
		binary.BigEndian.PutUint64(id[:8], uint64(i+1))
		binary.BigEndian.PutUint64(id[8:], uint64(i*7919+17))
		td := &store.TraceData{ID: id}
		d1 := chain.Evaluate(td)
		d2 := chain.Evaluate(td)
		if d1 != d2 {
			t.Fatalf("non-deterministic decision for trace %d: %+v vs %+v", i, d1, d2)
		}
		if d1.Keep {
			kept++
		}
	}

	ratio := float64(kept) / float64(total)
	if ratio < 0.22 || ratio > 0.28 {
		t.Fatalf("expected ~25%% sample rate, got %.4f (%d/%d)", ratio, kept, total)
	}
}
