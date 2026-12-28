package metrics

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime/trace"
	"strings"
	"sync"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	ErrFlightRecorderDisabled = errors.New("flight recorder is disabled")
	ErrFlightCooldownActive   = errors.New("flight recorder snapshot cooldown active")
)

type AdminServer struct {
	addr       string
	metrics    *Metrics
	frCfg      config.FlightRecorderConfig
	httpServer *http.Server
	listener   net.Listener
	serveDone  chan struct{}

	frMu     sync.Mutex
	fr       *trace.FlightRecorder
	lastSnap time.Time
}

func NewAdminServer(addr string, m *Metrics, frCfg config.FlightRecorderConfig) *AdminServer {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return &AdminServer{
		addr:    addr,
		metrics: m,
		frCfg:   frCfg,
		httpServer: &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
		serveDone: make(chan struct{}),
	}
}

func (s *AdminServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen admin %q: %w", s.addr, err)
	}
	s.listener = ln

	if s.frCfg.Enabled {
		fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{
			MinAge:   s.frCfg.MinAge,
			MaxBytes: s.frCfg.MaxBytes,
		})
		if err := fr.Start(); err != nil {
			_ = ln.Close()
			return fmt.Errorf("start flight recorder: %w", err)
		}
		s.frMu.Lock()
		s.fr = fr
		s.frMu.Unlock()
	}

	go func() {
		defer close(s.serveDone)
		_ = s.httpServer.Serve(ln)
	}()

	return nil
}

func (s *AdminServer) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *AdminServer) SnapshotOnOverload(reason string) (string, error) {
	s.frMu.Lock()
	defer s.frMu.Unlock()

	if s.fr == nil || !s.fr.Enabled() {
		return "", ErrFlightRecorderDisabled
	}
	if !s.lastSnap.IsZero() && time.Since(s.lastSnap) < s.frCfg.Cooldown {
		s.metrics.FlightSnapshots.WithLabelValues("cooldown").Inc()
		return "", ErrFlightCooldownActive
	}
	if err := os.MkdirAll(s.frCfg.OutputDir, 0o750); err != nil {
		s.metrics.FlightSnapshots.WithLabelValues("error").Inc()
		return "", fmt.Errorf("create flight output dir: %w", err)
	}

	filename := fmt.Sprintf("flight-%s-%d.trace", sanitizeReason(reason), time.Now().UnixNano())
	path := filepath.Join(s.frCfg.OutputDir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		s.metrics.FlightSnapshots.WithLabelValues("error").Inc()
		return "", fmt.Errorf("create flight snapshot file: %w", err)
	}

	_, writeErr := s.fr.WriteTo(f)
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(path)
		s.metrics.FlightSnapshots.WithLabelValues("error").Inc()
		return "", fmt.Errorf("write flight snapshot: %w", writeErr)
	}
	if closeErr != nil {
		s.metrics.FlightSnapshots.WithLabelValues("error").Inc()
		return "", fmt.Errorf("close flight snapshot: %w", closeErr)
	}

	s.lastSnap = time.Now()
	s.metrics.FlightSnapshots.WithLabelValues("ok").Inc()
	return path, nil
}

func (s *AdminServer) Shutdown(ctx context.Context) error {
	s.frMu.Lock()
	fr := s.fr
	s.fr = nil
	s.frMu.Unlock()

	if fr != nil && fr.Enabled() {
		fr.Stop()
	}

	if s.listener == nil {
		return nil
	}
	err := s.httpServer.Shutdown(ctx)
	<-s.serveDone
	return err
}

func sanitizeReason(r string) string {
	r = strings.TrimSpace(r)
	if r == "" {
		return "overload"
	}
	var b strings.Builder
	for _, ch := range r {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteRune(ch)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
