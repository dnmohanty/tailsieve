package policy

import (
	"fmt"
	"hash/fnv"
	"math"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/store"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

type Decision = store.Decision

type Rule interface {
	Name() string
	Match(td *store.TraceData) bool
}

type Chain struct {
	rules []Rule
}

func NewChain(cfgs []config.PolicyConfig) (*Chain, error) {
	rules := make([]Rule, 0, len(cfgs))
	for i, cfg := range cfgs {
		r, err := buildRule(cfg)
		if err != nil {
			return nil, fmt.Errorf("policy[%d] (%s): %w", i, cfg.Name, err)
		}
		rules = append(rules, r)
	}
	return &Chain{rules: rules}, nil
}

func (c *Chain) Evaluate(td *store.TraceData) Decision {
	if td == nil {
		return Decision{Keep: false}
	}
	for _, r := range c.rules {
		if r.Match(td) {
			return Decision{Keep: true, Policy: r.Name()}
		}
	}
	return Decision{Keep: false}
}

func buildRule(cfg config.PolicyConfig) (Rule, error) {
	switch cfg.Type {
	case "error":
		return &errorRule{name: cfg.Name}, nil
	case "latency":
		if cfg.MinLatency <= 0 {
			return nil, fmt.Errorf("min_latency must be positive")
		}
		return &latencyRule{name: cfg.Name, minLatency: cfg.MinLatency}, nil
	case "attribute":
		return newAttributeRule(cfg)
	case "probabilistic":
		if cfg.Percentage <= 0 || cfg.Percentage > 100 {
			return nil, fmt.Errorf("percentage must be in (0, 100]")
		}
		threshold := uint64(math.Round(cfg.Percentage * 100))
		if threshold > 10000 {
			threshold = 10000
		}
		return &probabilisticRule{name: cfg.Name, threshold: threshold}, nil
	default:
		return nil, fmt.Errorf("unsupported policy type %q", cfg.Type)
	}
}

type errorRule struct {
	name string
}

func (r *errorRule) Name() string {
	return r.name
}

func (r *errorRule) Match(td *store.TraceData) bool {
	if td.HasError {
		return true
	}
	for i := range td.Spans {
		sp := td.Spans[i].Span
		if sp != nil && sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
			return true
		}
	}
	return false
}

type latencyRule struct {
	name       string
	minLatency time.Duration
}

func (r *latencyRule) Name() string {
	return r.name
}

func (r *latencyRule) Match(td *store.TraceData) bool {
	dur := td.Duration()
	if dur == 0 && len(td.Spans) > 0 {
		var minStart, maxEnd uint64
		for i := range td.Spans {
			sp := td.Spans[i].Span
			if sp == nil {
				continue
			}
			st := sp.GetStartTimeUnixNano()
			en := sp.GetEndTimeUnixNano()
			if st > 0 && (minStart == 0 || st < minStart) {
				minStart = st
			}
			if en > maxEnd {
				maxEnd = en
			}
		}
		if maxEnd > minStart {
			dur = time.Duration(maxEnd - minStart)
		}
	}
	return dur > r.minLatency
}

type attributeRule struct {
	name     string
	key      string
	operator string
	strVal   string
	boolVal  bool
	numVal   float64
	hasStr   bool
	hasBool  bool
	hasNum   bool
}

func newAttributeRule(cfg config.PolicyConfig) (*attributeRule, error) {
	r := &attributeRule{
		name:     cfg.Name,
		key:      cfg.Key,
		operator: cfg.Operator,
	}
	if cfg.Operator == "exists" {
		return r, nil
	}
	switch v := cfg.Value.(type) {
	case string:
		r.strVal = v
		r.hasStr = true
	case bool:
		r.boolVal = v
		r.hasBool = true
	case int:
		r.numVal = float64(v)
		r.hasNum = true
	case int64:
		r.numVal = float64(v)
		r.hasNum = true
	case uint64:
		r.numVal = float64(v)
		r.hasNum = true
	case float64:
		r.numVal = v
		r.hasNum = true
	default:
		return nil, fmt.Errorf("unsupported attribute value type %T", cfg.Value)
	}
	switch cfg.Operator {
	case "gt", "gte", "lt", "lte":
		if !r.hasNum {
			return nil, fmt.Errorf("operator %q requires numeric value", cfg.Operator)
		}
	case "eq", "neq":
	default:
		return nil, fmt.Errorf("unsupported operator %q", cfg.Operator)
	}
	return r, nil
}

func (r *attributeRule) Name() string {
	return r.name
}

func (r *attributeRule) Match(td *store.TraceData) bool {
	for i := range td.Spans {
		rec := &td.Spans[i]
		if rec.Span != nil && r.matchAttrs(rec.Span.GetAttributes()) {
			return true
		}
		if rec.Resource != nil && r.matchAttrs(rec.Resource.GetAttributes()) {
			return true
		}
	}
	return false
}

func (r *attributeRule) matchAttrs(attrs []*commonpb.KeyValue) bool {
	for _, kv := range attrs {
		if kv == nil || kv.GetKey() != r.key {
			continue
		}
		if r.matchValue(kv.GetValue()) {
			return true
		}
	}
	return false
}

func (r *attributeRule) matchValue(val *commonpb.AnyValue) bool {
	if r.operator == "exists" {
		return true
	}
	if val == nil {
		return false
	}

	switch v := val.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		if !r.hasStr {
			return false
		}
		if r.operator == "eq" {
			return v.StringValue == r.strVal
		}
		if r.operator == "neq" {
			return v.StringValue != r.strVal
		}
		return false
	case *commonpb.AnyValue_BoolValue:
		if !r.hasBool {
			return false
		}
		if r.operator == "eq" {
			return v.BoolValue == r.boolVal
		}
		if r.operator == "neq" {
			return v.BoolValue != r.boolVal
		}
		return false
	case *commonpb.AnyValue_IntValue:
		if !r.hasNum {
			return false
		}
		return compareFloat(float64(v.IntValue), r.numVal, r.operator)
	case *commonpb.AnyValue_DoubleValue:
		if !r.hasNum {
			return false
		}
		return compareFloat(v.DoubleValue, r.numVal, r.operator)
	default:
		return false
	}
}

func compareFloat(actual, target float64, op string) bool {
	switch op {
	case "eq":
		return actual == target
	case "neq":
		return actual != target
	case "gt":
		return actual > target
	case "gte":
		return actual >= target
	case "lt":
		return actual < target
	case "lte":
		return actual <= target
	default:
		return false
	}
}

type probabilisticRule struct {
	name      string
	threshold uint64
}

func (r *probabilisticRule) Name() string {
	return r.name
}

func (r *probabilisticRule) Match(td *store.TraceData) bool {
	if r.threshold >= 10000 {
		return true
	}
	h := fnv.New64a()
	_, _ = h.Write(td.ID[:])
	return (h.Sum64() % 10000) < r.threshold
}
