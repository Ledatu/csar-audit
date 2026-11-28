// Command csar-audit is the centralized audit ingest and query service.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ledatu/csar-audit/internal/archive"
	"github.com/ledatu/csar-audit/internal/config"
	"github.com/ledatu/csar-audit/internal/consumer"
	"github.com/ledatu/csar-audit/internal/ingest"
	auditmetrics "github.com/ledatu/csar-audit/internal/metrics"
	"github.com/ledatu/csar-audit/internal/pipeline"
	"github.com/ledatu/csar-audit/internal/query"
	"github.com/ledatu/csar-audit/internal/rmq"
	"github.com/ledatu/csar-core/configload"
	"github.com/ledatu/csar-core/gatewayctx"
	"github.com/ledatu/csar-core/grpcserver"
	"github.com/ledatu/csar-core/health"
	"github.com/ledatu/csar-core/httpmiddleware"
	"github.com/ledatu/csar-core/httpserver"
	"github.com/ledatu/csar-core/logutil"
	"github.com/ledatu/csar-core/observe"
	"github.com/ledatu/csar-core/s3store"
	"github.com/ledatu/csar-core/tlsx"
	auditv1 "github.com/ledatu/csar-proto/csar/audit/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/reflection"
)

// Version is set at build time via ldflags.
var Version = "dev"

func main() {
	inner := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := slog.New(logutil.NewRedactingHandler(inner))

	sf := configload.NewSourceFlags()
	sf.RegisterFlags(flag.CommandLine)

	otlpEndpoint := ""
	otlpInsecure := false
	flag.StringVar(&otlpEndpoint, "otlp-endpoint", otlpEndpoint, "OTLP gRPC endpoint (empty disables tracing)")
	flag.BoolVar(&otlpInsecure, "otlp-insecure", otlpInsecure, "insecure OTLP connection")
	flag.Parse()

	if err := run(sf, otlpEndpoint, otlpInsecure, logger); err != nil {
		logger.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func run(sf *configload.SourceFlags, otlpEndpoint string, otlpInsecure bool, logger *slog.Logger) error {
	ctx := context.Background()

	srcParams := sf.SourceParams()
	cfg, err := configload.LoadInitial(ctx, &srcParams, logger, config.LoadFromBytes)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	ep := otlpEndpoint
	if ep == "" {
		ep = cfg.Tracing.Endpoint
	}
	sample := cfg.Tracing.SampleRatio
	if sample == 0 {
		sample = 1.0
	}

	tp, err := observe.InitTracer(ctx, observe.TraceConfig{
		ServiceName:    cfg.Service.Name,
		ServiceVersion: Version,
		Endpoint:       ep,
		SampleRate:     sample,
		Insecure:       otlpInsecure,
	})
	if err != nil {
		return fmt.Errorf("init tracer: %w", err)
	}
	defer func() { _ = tp.Close() }()

	reg := observe.NewRegistry()

	pool, pgStore, err := openPostgres(ctx, cfg, logger)
	if err != nil {
		return err
	}
	if pool != nil {
		defer pool.Close()
	}

	rmqCfg := rmq.ConnectionConfig{
		URL:            cfg.RabbitMQ.URL,
		ReconnectDelay: cfg.RabbitMQ.ReconnectDelay.Std(),
	}
	cm := rmq.NewConnectionManager(rmqCfg, logger.With("component", "rabbitmq"))
	if err := cm.Connect(ctx); err != nil {
		return fmt.Errorf("rabbitmq connect: %w", err)
	}
	defer func() { _ = cm.Close() }()

	if err := declareAuditQueues(cm, cfg.Consumer.Queue, cfg.Consumer.DLQ); err != nil {
		return fmt.Errorf("declare rabbitmq queues: %w", err)
	}

	pub := rmq.NewPublisher(cm, cfg.Consumer.Queue.Name)

	var bufDepth func() float64
	m := auditmetrics.New(reg, func() float64 {
		if bufDepth != nil {
			return bufDepth()
		}
		return 0
	})
	if cfg.Database.IngestOnly {
		m.PersistencePaused.Set(1)
		logger.Warn("audit persistence intentionally paused; ingestion requires broker confirmation")
	}

	buf := pipeline.NewBuffer(cfg.Ingest.BufferSize, cfg.Ingest.PublisherWorkers, pub, logger, &pipeline.BufferMetrics{
		EventsPublished: m.EventsPublished,
		EventsDropped:   m.EventsDropped,
	}, cfg.Ingest.ReceiptTimeout.Std())
	defer buf.Close()
	bufDepth = func() float64 { return float64(buf.Depth()) }

	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()
	if pool != nil {
		if err := (&archive.Jobs{Pool: pool}).RegisterRetentionMetrics(reg); err != nil {
			return err
		}
	}
	if cfg.Archive.Enabled {
		jobs := &archive.Jobs{Pool: pool, MinimumAge: cfg.Archive.MinimumAge.Std(), BatchSize: cfg.Archive.Retirement.BatchSize}
		if err := jobs.Migrate(ctx); err != nil {
			return fmt.Errorf("archive metadata migration: %w", err)
		}
		objects, err := s3store.NewClient(&s3store.Config{Bucket: cfg.Archive.Bucket, Endpoint: cfg.Archive.Endpoint, Region: cfg.Archive.Region, Prefix: cfg.Archive.Prefix, Auth: cfg.Archive.Auth}, logger.With("component", "archive-s3"))
		if err != nil {
			return err
		}
		if err := jobs.RegisterMetrics(reg); err != nil {
			_ = objects.Close()
			return err
		}
		worker := &archive.Worker{Jobs: jobs, Objects: archive.S3Objects{Client: objects}, Environment: cfg.Archive.Environment}
		archiveCtx, stopArchive := context.WithCancel(appCtx)
		archiveDone := make(chan struct{})
		go func() { defer close(archiveDone); worker.Run(archiveCtx, logger.With("component", "archive")) }()
		defer func() { stopArchive(); <-archiveDone; _ = objects.Close() }()
	}
	if !cfg.Database.IngestOnly {
		go consumer.Run(appCtx, cm, pgStore, cfg, logger, &consumer.ConsumerMetrics{
			BatchSize:         m.BatchSize,
			BatchFlushSeconds: m.BatchFlushSeconds,
			EventsWritten:     m.EventsWritten,
			ConsumerErrors:    m.ConsumerErrors,
		})
	}

	mux := http.NewServeMux()
	mux.Handle("POST /ingest", ingest.NewHTTPHandler(buf, logger, cfg.Ingest.ReceiptTimeout.Std()))
	var lister query.Lister
	if pgStore != nil {
		lister = pgStore
	}
	query.New(lister).Register(mux)

	trust := buildTrustFunc(cfg)
	httpStack := httpmiddleware.Chain(
		httpmiddleware.RequestID,
		httpmiddleware.AccessLog(logger.With("component", "http")),
		httpmiddleware.Recover(logger),
		httpmiddleware.MaxBodySize(1<<20),
		gatewayctx.TrustedMiddleware(trust),
	)

	var httpTLS *tlsx.ServerConfig
	if cfg.TLS.CertFile != "" || cfg.TLS.KeyFile != "" {
		tlsCfg := cfg.TLS.ToTLSx()
		httpTLS = &tlsCfg
	}

	httpSrv, err := httpserver.New(&httpserver.Config{
		Addr:         cfg.HTTPAddr(),
		Handler:      httpStack(mux),
		TLS:          httpTLS,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
	}, logger.With("component", "http_server"))
	if err != nil {
		return fmt.Errorf("http server: %w", err)
	}

	var grpcOpts []grpc.ServerOption
	if cfg.GRPC.TLS.CertFile != "" || cfg.GRPC.TLS.KeyFile != "" {
		tc, err := tlsx.NewServerTLSConfig(cfg.GRPC.TLS.ToTLSx())
		if err != nil {
			return fmt.Errorf("grpc tls: %w", err)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tc)))
		logger.Info("gRPC TLS enabled")
	}

	grpcServer := grpc.NewServer(grpcOpts...)
	auditv1.RegisterAuditIngestServiceServer(grpcServer, ingest.NewGRPC(buf, cfg.Ingest.ReceiptTimeout.Std()))
	if cfg.GRPC.Reflection {
		reflection.Register(grpcServer)
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr())
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}

	rc := health.NewReadinessChecker(Version, true)
	rc.Register("rabbitmq", func() health.CheckStatus {
		if cm.IsConnected() {
			return health.CheckStatus{Status: "ok"}
		}
		return health.CheckStatus{Status: "fail", Detail: "not connected"}
	})
	if cfg.Database.IngestOnly {
		rc.Register("audit_persistence", func() health.CheckStatus {
			return health.CheckStatus{Status: "ok", Detail: "ingest-only: PG persistence paused; events retained in RabbitMQ"}
		})
	} else {
		rc.Register("postgres", func() health.CheckStatus {
			cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := pool.Ping(cctx); err != nil {
				return health.CheckStatus{Status: "fail", Detail: err.Error()}
			}
			return health.CheckStatus{Status: "ok"}
		})
	}
	rc.Register("audit_buffer", func() health.CheckStatus {
		capacity := buf.Capacity()
		if capacity == 0 {
			return health.CheckStatus{Status: "ok"}
		}
		depth := buf.Depth()
		if float64(depth)/float64(capacity) >= 0.8 {
			return health.CheckStatus{Status: "degraded", Detail: "buffer over 80% full"}
		}
		return health.CheckStatus{Status: "ok"}
	})

	rc.Register("grpc_server", health.TCPDialCheck(cfg.GRPCAddr(), time.Second))

	healthSidecar, err := health.NewSidecar(health.SidecarConfig{
		Addr:      cfg.HealthAddr(),
		Version:   Version,
		Readiness: rc,
		Metrics:   observe.MetricsHandler(reg),
		Logger:    logger.With("component", "health"),
	})
	if err != nil {
		return fmt.Errorf("health sidecar: %w", err)
	}
	go func() {
		if err := healthSidecar.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health sidecar error", "error", err)
		}
	}()

	go func() {
		if err := grpcServer.Serve(grpcLis); err != nil {
			logger.Error("grpc server error", "error", err)
		}
	}()

	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "error", err)
		}
	}()

	logger.Info("csar-audit started",
		"http", cfg.HTTPAddr(),
		"grpc", cfg.GRPCAddr(),
		"health", cfg.HealthAddr(),
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down", "signal", fmt.Sprintf("%v", sig))

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	appCancel()

	if err := grpcserver.Shutdown(shutdownCtx, grpcServer); err != nil {
		logger.Warn("gRPC shutdown forced at deadline", "error", err)
	}

	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown", "error", err)
	}

	if err := healthSidecar.Shutdown(shutdownCtx); err != nil {
		logger.Error("health sidecar shutdown", "error", err)
	}

	return nil
}

func buildTrustFunc(cfg *config.Config) gatewayctx.TrustFunc {
	cnm := cfg.HTTP.AllowedClientCN
	if cnm == "" {
		return func(*http.Request) error { return nil }
	}
	return func(r *http.Request) error {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			return fmt.Errorf("client certificate required")
		}
		if peer := r.TLS.PeerCertificates[0]; peer.Subject.CommonName != cnm {
			return fmt.Errorf("client CN %q not authorized", peer.Subject.CommonName)
		}
		return nil
	}
}

func declareAuditQueues(cm *rmq.ConnectionManager, queue config.ConsumerQueueConfig, dlq config.ConsumerDLQConfig) error {
	ch, err := cm.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	queueArgs := rmq.QueueDeclareArgs(queue.Type, nil)
	if _, err := ch.QueueDeclare(queue.Name, queue.Durable, false, false, false, queueArgs); err != nil {
		return fmt.Errorf("declare queue %s: %w", queue.Name, err)
	}

	dlqArgs := rmq.QueueDeclareArgs(dlq.Type, nil)
	if _, err := ch.QueueDeclare(dlq.Name, dlq.Durable, false, false, false, dlqArgs); err != nil {
		return fmt.Errorf("declare dlq %s: %w", dlq.Name, err)
	}
	return nil
}
