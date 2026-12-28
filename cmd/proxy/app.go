package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dnmohanty/tailsieve/internal/config"
	"github.com/dnmohanty/tailsieve/internal/exporter"
	"github.com/dnmohanty/tailsieve/internal/ingest"
	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
	"github.com/dnmohanty/tailsieve/internal/policy"
	"github.com/dnmohanty/tailsieve/internal/store"
)

type App struct {
	cfg      *config.Config
	logger   *slog.Logger
	metrics  *metrics.Metrics
	admin    *metrics.AdminServer
	limiter  *memory.Limiter
	store    *store.ShardedStore
	sched    *store.Scheduler
	exporter *exporter.Exporter
	grpcSrv  *ingest.GRPCServer
	httpSrv  *ingest.HTTPServer

	snapCh   chan string
	snapDone chan struct{}
	stopOnce sync.Once
	started  bool
}

func NewApp(cfg *config.Config, logger *slog.Logger) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}

	m := metrics.New()
	admin := metrics.NewAdminServer(cfg.Server.AdminAddr, m, cfg.FlightRecorder)
	lim := memory.NewLimiter(cfg.Memory, m)

	chain, err := policy.NewChain(cfg.Policies)
	if err != nil {
		return nil, fmt.Errorf("build policy chain: %w", err)
	}

	exp, err := exporter.New(cfg.Exporter, m, logger)
	if err != nil {
		return nil, fmt.Errorf("create exporter: %w", err)
	}

	st := store.NewShardedStore(cfg.Store, lim, m)
	sched := store.NewScheduler(
		st,
		chain,
		func(td *store.TraceData, _ store.Decision) {
			exp.EnqueueTrace(td)
		},
		func(rec store.SpanRecord, _ store.Decision) {
			exp.EnqueueSpan(rec)
		},
		m,
	)

	app := &App{
		cfg:      cfg,
		logger:   logger,
		metrics:  m,
		admin:    admin,
		limiter:  lim,
		store:    st,
		sched:    sched,
		exporter: exp,
		snapCh:   make(chan string, 1),
		snapDone: make(chan struct{}),
	}

	pipe := ingest.NewPipeline(sched, m, app.triggerOverloadSnapshot)
	app.grpcSrv = ingest.NewGRPCServer(cfg.Server.GRPCAddr, cfg.Server.MaxRecvMsgBytes, pipe)
	app.httpSrv = ingest.NewHTTPServer(cfg.Server.HTTPAddr, cfg.Server.MaxRecvMsgBytes, pipe)

	return app, nil
}

func (a *App) triggerOverloadSnapshot(reason string) {
	if !a.cfg.FlightRecorder.Enabled {
		return
	}
	select {
	case a.snapCh <- reason:
	default:
	}
}

func (a *App) runSnapshotWorker() {
	defer close(a.snapDone)
	for reason := range a.snapCh {
		path, err := a.admin.SnapshotOnOverload(reason)
		if err != nil {
			if !errors.Is(err, metrics.ErrFlightCooldownActive) && !errors.Is(err, metrics.ErrFlightRecorderDisabled) {
				a.logger.Warn("flight recorder snapshot failed", "reason", reason, "error", err)
			}
			continue
		}
		a.logger.Warn("flight recorder snapshot captured", "reason", reason, "path", path)
	}
}

func (a *App) Start() error {
	if err := a.admin.Start(); err != nil {
		_ = a.exporter.Close(context.Background())
		return err
	}
	a.started = true
	go a.runSnapshotWorker()
	a.sched.Start()

	if err := a.grpcSrv.Start(); err != nil {
		_ = a.Shutdown(context.Background())
		return err
	}
	if err := a.httpSrv.Start(); err != nil {
		_ = a.Shutdown(context.Background())
		return err
	}

	a.logger.Info("tailsieve started",
		"grpc_addr", a.grpcSrv.Addr(),
		"http_addr", a.httpSrv.Addr(),
		"admin_addr", a.admin.Addr(),
		"shards", a.store.NumShards(),
		"soft_limit_bytes", a.limiter.SoftLimit(),
		"hard_limit_bytes", a.limiter.HardLimit(),
	)
	return nil
}

func (a *App) GRPCAddr() string {
	return a.grpcSrv.Addr()
}

func (a *App) HTTPAddr() string {
	return a.httpSrv.Addr()
}

func (a *App) AdminAddr() string {
	return a.admin.Addr()
}

func (a *App) BufferedBytes() int64 {
	return a.limiter.CurrentBytes()
}

func (a *App) Shutdown(ctx context.Context) error {
	var shutdownErr error
	a.stopOnce.Do(func() {
		var errs []error

		if err := a.grpcSrv.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown grpc: %w", err))
		}
		if err := a.httpSrv.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown http: %w", err))
		}

		a.sched.Stop()
		drained := a.sched.DrainAndEvaluate(time.Now())

		if err := a.exporter.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close exporter: %w", err))
		}

		close(a.snapCh)
		if a.started {
			<-a.snapDone
		}

		if err := a.admin.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown admin: %w", err))
		}

		a.logger.Info("tailsieve stopped",
			"drained_traces", drained,
			"remaining_bytes", a.limiter.CurrentBytes(),
		)
		shutdownErr = errors.Join(errs...)
	})
	return shutdownErr
}
