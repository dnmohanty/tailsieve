package metrics

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestAdminServerEndpointsAndFlightRecorder(t *testing.T) {
	m := New()
	m.IngestedSpans.Add(42)
	m.SampledTraces.WithLabelValues("errors").Inc()
	m.DroppedTraces.WithLabelValues("hard_limit").Inc()

	dir := t.TempDir()
	frCfg := config.FlightRecorderConfig{
		Enabled:   true,
		MinAge:    time.Second,
		MaxBytes:  1024 * 1024,
		OutputDir: dir,
		Cooldown:  time.Minute,
	}

	srv := NewAdminServer("127.0.0.1:0", m, frCfg)
	if err := srv.Start(); err != nil {
		t.Fatalf("start admin server: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown admin server: %v", err)
		}
	}()

	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()

	base := "http://" + srv.Addr()

	resp, err := client.Get(base + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /healthz: %v", err)
	}
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Fatalf("unexpected /healthz response: status=%d body=%q", resp.StatusCode, string(body))
	}

	resp, err = client.Get(base + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", resp.StatusCode)
	}
	text := string(body)
	for _, want := range []string{
		"tailsieve_ingested_spans_total 42",
		`tailsieve_sampled_traces_total{policy="errors"} 1`,
		`tailsieve_dropped_traces_total{reason="hard_limit"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected metric %q in /metrics output", want)
		}
	}

	resp, err = client.Get(base + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /debug/pprof/, got %d", resp.StatusCode)
	}

	snapPath, err := srv.SnapshotOnOverload("hard-limit")
	if err != nil {
		t.Fatalf("SnapshotOnOverload: %v", err)
	}
	info, err := os.Stat(snapPath)
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected non-empty flight snapshot file")
	}

	_, err = srv.SnapshotOnOverload("hard-limit")
	if !errors.Is(err, ErrFlightCooldownActive) {
		t.Fatalf("expected ErrFlightCooldownActive, got %v", err)
	}
}
