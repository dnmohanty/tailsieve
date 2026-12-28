package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefaultConfigValid(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected default config to be valid, got %v", err)
	}
}

func TestParseValidYAML(t *testing.T) {
	raw := []byte(`
server:
  grpc_addr: ":14317"
  http_addr: ":14318"
  admin_addr: ":19090"
store:
  num_shards: 32
  decision_wait: 3s
  tick_interval: 50ms
memory:
  soft_limit_bytes: 1048576
  hard_limit_bytes: 2097152
exporter:
  endpoint: "jaeger:4317"
policies:
  - name: "errors"
    type: "error"
  - name: "llm-large-output"
    type: "attribute"
    key: "gen_ai.usage.output_tokens"
    operator: "gt"
    value: 1000
  - name: "openai-traffic"
    type: "attribute"
    key: "gen_ai.system"
    operator: "eq"
    value: "openai"
  - name: "baseline"
    type: "probabilistic"
    percentage: 5.5
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if cfg.Store.NumShards != 32 {
		t.Fatalf("expected 32 shards, got %d", cfg.Store.NumShards)
	}
	if cfg.Store.DecisionWait != 3*time.Second {
		t.Fatalf("expected 3s decision_wait, got %v", cfg.Store.DecisionWait)
	}
	if len(cfg.Policies) != 4 {
		t.Fatalf("expected 4 policies, got %d", len(cfg.Policies))
	}
}

func TestParseRejectsUnknownField(t *testing.T) {
	raw := []byte(`
store:
  non_existent_knob: 123
`)
	_, err := Parse(raw)
	if err == nil {
		t.Fatal("expected error for unknown YAML field")
	}
}

func TestLoadFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := []byte("exporter:\n  endpoint: \"localhost:4317\"\n")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Exporter.Endpoint != "localhost:4317" {
		t.Fatalf("unexpected endpoint: %s", cfg.Exporter.Endpoint)
	}
}

func TestValidateRejections(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:    "non-power-of-two shards",
			mutate:  func(c *Config) { c.Store.NumShards = 48 },
			wantErr: "power of 2",
		},
		{
			name:    "shards above 256",
			mutate:  func(c *Config) { c.Store.NumShards = 512 },
			wantErr: "power of 2",
		},
		{
			name:    "tick exceeds decision wait",
			mutate:  func(c *Config) { c.Store.TickInterval = 10 * time.Second },
			wantErr: "tick_interval",
		},
		{
			name:    "hard limit not greater than soft",
			mutate:  func(c *Config) { c.Memory.HardLimitBytes = c.Memory.SoftLimitBytes },
			wantErr: "hard_limit_bytes",
		},
		{
			name:    "empty policies",
			mutate:  func(c *Config) { c.Policies = nil },
			wantErr: "at least one sampling policy",
		},
		{
			name: "duplicate policy name",
			mutate: func(c *Config) {
				c.Policies = []PolicyConfig{
					{Name: "dup", Type: "error"},
					{Name: "dup", Type: "error"},
				}
			},
			wantErr: "duplicate policy name",
		},
		{
			name: "numeric operator with string value",
			mutate: func(c *Config) {
				c.Policies = []PolicyConfig{
					{Name: "bad", Type: "attribute", Key: "k", Operator: "gt", Value: "not-a-number"},
				}
			},
			wantErr: "numeric value",
		},
		{
			name: "probabilistic out of range",
			mutate: func(c *Config) {
				c.Policies = []PolicyConfig{
					{Name: "bad", Type: "probabilistic", Percentage: 101},
				}
			},
			wantErr: "percentage",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}
