package ingest

import (
	"context"
	"fmt"
	"net"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	collectortracepb.UnimplementedTraceServiceServer
	addr      string
	pipeline  *Pipeline
	server    *grpc.Server
	listener  net.Listener
	serveDone chan struct{}
}

func NewGRPCServer(addr string, maxRecvBytes int, pipeline *Pipeline) *GRPCServer {
	opts := []grpc.ServerOption{
		grpc.InitialWindowSize(1 << 20),
		grpc.InitialConnWindowSize(4 << 20),
	}
	if maxRecvBytes > 0 {
		opts = append(opts, grpc.MaxRecvMsgSize(maxRecvBytes))
	}

	s := &GRPCServer{
		addr:      addr,
		pipeline:  pipeline,
		server:    grpc.NewServer(opts...),
		serveDone: make(chan struct{}),
	}
	collectortracepb.RegisterTraceServiceServer(s.server, s)
	return s
}

func (s *GRPCServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen grpc %q: %w", s.addr, err)
	}
	s.listener = ln

	go func() {
		defer close(s.serveDone)
		_ = s.server.Serve(ln)
	}()

	return nil
}

func (s *GRPCServer) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *GRPCServer) Export(_ context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	res := s.pipeline.Process(req)
	if res.HardLimit {
		return nil, status.Error(codes.ResourceExhausted, "hard memory limit reached")
	}
	resp := &collectortracepb.ExportTraceServiceResponse{}
	if res.Rejected > 0 {
		resp.PartialSuccess = &collectortracepb.ExportTracePartialSuccess{
			RejectedSpans: int64(res.Rejected),
		}
	}
	return resp, nil
}

func (s *GRPCServer) Shutdown(ctx context.Context) error {
	if s.listener == nil {
		return nil
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.server.GracefulStop()
	}()

	select {
	case <-stopped:
		<-s.serveDone
		return nil
	case <-ctx.Done():
		s.server.Stop()
		<-stopped
		<-s.serveDone
		return ctx.Err()
	}
}
