package ingest

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

type HTTPServer struct {
	addr         string
	maxRecvBytes int64
	pipeline     *Pipeline
	server       *http.Server
	listener     net.Listener
	serveDone    chan struct{}
}

func NewHTTPServer(addr string, maxRecvBytes int, pipeline *Pipeline) *HTTPServer {
	s := &HTTPServer{
		addr:         addr,
		maxRecvBytes: int64(maxRecvBytes),
		pipeline:     pipeline,
		serveDone:    make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", s.handleTraces)
	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

func (s *HTTPServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen http %q: %w", s.addr, err)
	}
	s.listener = ln

	go func() {
		defer close(s.serveDone)
		_ = s.server.Serve(ln)
	}()

	return nil
}

func (s *HTTPServer) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *HTTPServer) Shutdown(ctx context.Context) error {
	if s.listener == nil {
		return nil
	}
	err := s.server.Shutdown(ctx)
	<-s.serveDone
	return err
}

func (s *HTTPServer) handleTraces(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/x-protobuf") {
		http.Error(w, "unsupported content type", http.StatusUnsupportedMediaType)
		return
	}

	var reader io.Reader = r.Body
	if s.maxRecvBytes > 0 {
		reader = http.MaxBytesReader(w, r.Body, s.maxRecvBytes)
	}

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gr, err := gzip.NewReader(reader)
		if err != nil {
			http.Error(w, "invalid gzip body", http.StatusBadRequest)
			return
		}
		defer func() { _ = gr.Close() }()
		if s.maxRecvBytes > 0 {
			reader = io.LimitReader(gr, s.maxRecvBytes+1)
		} else {
			reader = gr
		}
	}

	body, err := io.ReadAll(reader)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	if s.maxRecvBytes > 0 && int64(len(body)) > s.maxRecvBytes {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}

	var req collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid otlp protobuf payload", http.StatusBadRequest)
		return
	}

	res := s.pipeline.Process(&req)
	if res.HardLimit {
		http.Error(w, "hard memory limit reached", http.StatusTooManyRequests)
		return
	}

	resp := &collectortracepb.ExportTraceServiceResponse{}
	if res.Rejected > 0 {
		resp.PartialSuccess = &collectortracepb.ExportTracePartialSuccess{
			RejectedSpans: int64(res.Rejected),
		}
	}
	out, err := proto.Marshal(resp)
	if err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}
