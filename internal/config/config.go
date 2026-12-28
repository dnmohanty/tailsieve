package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server         ServerConfig         `yaml:"server"`
	Store          StoreConfig          `yaml:"store"`
	Memory         MemoryConfig         `yaml:"memory"`
	Exporter       ExporterConfig       `yaml:"exporter"`
	FlightRecorder FlightRecorderConfig `yaml:"flight_recorder"`
	Policies       []PolicyConfig       `yaml:"policies"`
}

type ServerConfig struct {
	GRPCAddr        string        `yaml:"grpc_addr"`
	HTTPAddr        string        `yaml:"http_addr"`
	AdminAddr       string        `yaml:"admin_addr"`
	MaxRecvMsgBytes int           `yaml:"max_recv_msg_bytes"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}

type StoreConfig struct {
	NumShards             int           `yaml:"num_shards"`
	DecisionWait          time.Duration `yaml:"decision_wait"`
	TickInterval          time.Duration `yaml:"tick_interval"`
	InitialSpansPerTrace  int           `yaml:"initial_spans_per_trace"`
	LateDecisionCacheSize int           `yaml:"late_decision_cache_size"`
	LateDecisionTTL       time.Duration `yaml:"late_decision_ttl"`
}

type MemoryConfig struct {
	SoftLimitBytes        int64 `yaml:"soft_limit_bytes"`
	HardLimitBytes        int64 `yaml:"hard_limit_bytes"`
	PerSpanOverheadBytes  int64 `yaml:"per_span_overhead_bytes"`
	PerTraceOverheadBytes int64 `yaml:"per_trace_overhead_bytes"`
}

type ExporterConfig struct {
	Endpoint       string        `yaml:"endpoint"`
	Insecure       bool          `yaml:"insecure"`
	QueueSize      int           `yaml:"queue_size"`
	MaxBatchSize   int           `yaml:"max_batch_size"`
	FlushInterval  time.Duration `yaml:"flush_interval"`
	ExportTimeout  time.Duration `yaml:"export_timeout"`
	MaxRetries     int           `yaml:"max_retries"`
	InitialBackoff time.Duration `yaml:"initial_backoff"`
	MaxBackoff     time.Duration `yaml:"max_backoff"`
}

type FlightRecorderConfig struct {
	Enabled   bool          `yaml:"enabled"`
	MinAge    time.Duration `yaml:"min_age"`
	MaxBytes  uint64        `yaml:"max_bytes"`
	OutputDir string        `yaml:"output_dir"`
	Cooldown  time.Duration `yaml:"cooldown"`
}

type PolicyConfig struct {
	Name       string        `yaml:"name"`
	Type       string        `yaml:"type"`
	MinLatency time.Duration `yaml:"min_latency"`
	Key        string        `yaml:"key"`
	Operator   string        `yaml:"operator"`
	Value      any           `yaml:"value"`
	Percentage float64       `yaml:"percentage"`
}

func Default() *Config {
	return &Config{
		Server: ServerConfig{
			GRPCAddr:        ":4317",
			HTTPAddr:        ":4318",
			AdminAddr:       ":9090",
			MaxRecvMsgBytes: 16 * 1024 * 1024,
			ShutdownTimeout: 10 * time.Second,
		},
		Store: StoreConfig{
			NumShards:             64,
			DecisionWait:          5 * time.Second,
			TickInterval:          100 * time.Millisecond,
			InitialSpansPerTrace:  8,
			LateDecisionCacheSize: 65536,
			LateDecisionTTL:       30 * time.Second,
		},
		Memory: MemoryConfig{
			SoftLimitBytes:        192 * 1024 * 1024,
			HardLimitBytes:        256 * 1024 * 1024,
			PerSpanOverheadBytes:  128,
			PerTraceOverheadBytes: 256,
		},
		Exporter: ExporterConfig{
			Endpoint:       "127.0.0.1:4319",
			Insecure:       true,
			QueueSize:      4096,
			MaxBatchSize:   512,
			FlushInterval:  200 * time.Millisecond,
			ExportTimeout:  5 * time.Second,
			MaxRetries:     3,
			InitialBackoff: 50 * time.Millisecond,
			MaxBackoff:     2 * time.Second,
		},
		FlightRecorder: FlightRecorderConfig{
			Enabled:   true,
			MinAge:    5 * time.Second,
			MaxBytes:  4 * 1024 * 1024,
			OutputDir: ".",
			Cooldown:  30 * time.Second,
		},
		Policies: []PolicyConfig{
			{
				Name: "errors",
				Type: "error",
			},
			{
				Name:       "tail-latency",
				Type:       "latency",
				MinLatency: 500 * time.Millisecond,
			},
			{
				Name:       "baseline-sample",
				Type:       "probabilistic",
				Percentage: 10,
			},
		},
	}
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data)
}

func Parse(data []byte) (*Config, error) {
	cfg := Default()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config is nil")
	}
	if strings.TrimSpace(c.Server.GRPCAddr) == "" {
		return errors.New("server.grpc_addr must not be empty")
	}
	if strings.TrimSpace(c.Server.HTTPAddr) == "" {
		return errors.New("server.http_addr must not be empty")
	}
	if strings.TrimSpace(c.Server.AdminAddr) == "" {
		return errors.New("server.admin_addr must not be empty")
	}
	if c.Server.MaxRecvMsgBytes <= 0 {
		return errors.New("server.max_recv_msg_bytes must be positive")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return errors.New("server.shutdown_timeout must be positive")
	}
	if !isPowerOfTwo(c.Store.NumShards) || c.Store.NumShards > 256 {
		return fmt.Errorf("store.num_shards must be a power of 2 between 1 and 256, got %d", c.Store.NumShards)
	}
	if c.Store.DecisionWait <= 0 {
		return errors.New("store.decision_wait must be positive")
	}
	if c.Store.TickInterval <= 0 {
		return errors.New("store.tick_interval must be positive")
	}
	if c.Store.TickInterval > c.Store.DecisionWait {
		return errors.New("store.tick_interval must not exceed store.decision_wait")
	}
	if c.Store.InitialSpansPerTrace <= 0 {
		return errors.New("store.initial_spans_per_trace must be positive")
	}
	if c.Store.LateDecisionCacheSize <= 0 {
		return errors.New("store.late_decision_cache_size must be positive")
	}
	if c.Store.LateDecisionTTL <= 0 {
		return errors.New("store.late_decision_ttl must be positive")
	}
	if c.Memory.SoftLimitBytes <= 0 {
		return errors.New("memory.soft_limit_bytes must be positive")
	}
	if c.Memory.HardLimitBytes <= c.Memory.SoftLimitBytes {
		return errors.New("memory.hard_limit_bytes must be strictly greater than memory.soft_limit_bytes")
	}
	if c.Memory.PerSpanOverheadBytes < 0 || c.Memory.PerTraceOverheadBytes < 0 {
		return errors.New("memory overhead bytes must be non-negative")
	}
	if strings.TrimSpace(c.Exporter.Endpoint) == "" {
		return errors.New("exporter.endpoint must not be empty")
	}
	if c.Exporter.QueueSize <= 0 {
		return errors.New("exporter.queue_size must be positive")
	}
	if c.Exporter.MaxBatchSize <= 0 {
		return errors.New("exporter.max_batch_size must be positive")
	}
	if c.Exporter.FlushInterval <= 0 {
		return errors.New("exporter.flush_interval must be positive")
	}
	if c.Exporter.ExportTimeout <= 0 {
		return errors.New("exporter.export_timeout must be positive")
	}
	if c.Exporter.MaxRetries < 0 {
		return errors.New("exporter.max_retries must be non-negative")
	}
	if c.Exporter.InitialBackoff <= 0 || c.Exporter.MaxBackoff < c.Exporter.InitialBackoff {
		return errors.New("exporter backoff bounds are invalid")
	}
	if c.FlightRecorder.Enabled {
		if c.FlightRecorder.MinAge <= 0 {
			return errors.New("flight_recorder.min_age must be positive when enabled")
		}
		if c.FlightRecorder.MaxBytes == 0 {
			return errors.New("flight_recorder.max_bytes must be positive when enabled")
		}
		if strings.TrimSpace(c.FlightRecorder.OutputDir) == "" {
			return errors.New("flight_recorder.output_dir must not be empty when enabled")
		}
		if c.FlightRecorder.Cooldown <= 0 {
			return errors.New("flight_recorder.cooldown must be positive when enabled")
		}
	}
	if len(c.Policies) == 0 {
		return errors.New("at least one sampling policy is required")
	}
	seen := make(map[string]struct{}, len(c.Policies))
	for i, p := range c.Policies {
		if err := validatePolicy(p); err != nil {
			return fmt.Errorf("policies[%d]: %w", i, err)
		}
		if _, dup := seen[p.Name]; dup {
			return fmt.Errorf("policies[%d]: duplicate policy name %q", i, p.Name)
		}
		seen[p.Name] = struct{}{}
	}
	return nil
}

func validatePolicy(p PolicyConfig) error {
	if strings.TrimSpace(p.Name) == "" {
		return errors.New("name must not be empty")
	}
	switch p.Type {
	case "error":
		return nil
	case "latency":
		if p.MinLatency <= 0 {
			return errors.New("latency policy requires positive min_latency")
		}
		return nil
	case "attribute":
		if strings.TrimSpace(p.Key) == "" {
			return errors.New("attribute policy requires non-empty key")
		}
		switch p.Operator {
		case "exists":
			return nil
		case "eq", "neq":
			if p.Value == nil {
				return fmt.Errorf("operator %q requires value", p.Operator)
			}
			return nil
		case "gt", "gte", "lt", "lte":
			if !isNumeric(p.Value) {
				return fmt.Errorf("operator %q requires numeric value", p.Operator)
			}
			return nil
		default:
			return fmt.Errorf("unsupported attribute operator %q", p.Operator)
		}
	case "probabilistic":
		if p.Percentage <= 0 || p.Percentage > 100 {
			return errors.New("probabilistic policy requires percentage in (0, 100]")
		}
		return nil
	default:
		return fmt.Errorf("unsupported policy type %q", p.Type)
	}
}

func isPowerOfTwo(n int) bool {
	return n > 0 && (n&(n-1)) == 0
}

func isNumeric(v any) bool {
	switch v.(type) {
	case int, int64, uint64, float64:
		return true
	default:
		return false
	}
}
