// Command estafet is the server.
//
//	estafet serve        run the server (default)
//	estafet migrate      update the database schema and exit
//	estafet healthcheck  exit with 0 if a local server is ready
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/Roy-Zidomi/estafet/server/api"
	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/metrics"
	"github.com/Roy-Zidomi/estafet/server/store"
	"github.com/Roy-Zidomi/estafet/server/telemetry"
	"github.com/Roy-Zidomi/estafet/server/timer"
)

func main() { os.Exit(run()) }

func run() (exitCode int) {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	command := "serve"
	if len(os.Args) > 1 {
		command = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch command {
	case "serve":
		err = serve(ctx, log)
	case "migrate":
		err = migrate(ctx)
	case "healthcheck":
		err = healthcheck(ctx)
	default:
		err = fmt.Errorf("unknown command %q: use serve, migrate or healthcheck", command)
	}
	if err != nil {
		log.Error("estafet stopped", "command", command, "error", err)
		return 1
	}
	return 0
}

type config struct {
	databaseURL   string
	listen        string
	metricsListen string // empty means no metrics endpoint
	dbMaxConns    int32
	engine        engine.Config
	api           api.Config
	timer         timer.Config
}

func loadConfig() (config, error) {
	var errs []error
	duration := func(name string) time.Duration {
		value := os.Getenv(name)
		if value == "" {
			return 0 // the package that uses it applies its default
		}
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration such as 10s, got %q", name, value))
		}
		return d
	}
	integer := func(name string, fallback int) int {
		value := os.Getenv(name)
		if value == "" {
			return fallback
		}
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive number, got %q", name, value))
		}
		return n
	}
	cfg := config{
		databaseURL:   os.Getenv("ESTAFET_DATABASE_URL"),
		listen:        envOr("ESTAFET_LISTEN", ":7233"),
		metricsListen: os.Getenv("ESTAFET_METRICS_LISTEN"),
		dbMaxConns:    int32(integer("ESTAFET_DB_MAX_CONNS", 20)),
		engine:        engine.Config{WorkflowTaskLease: duration("ESTAFET_WORKFLOW_TASK_LEASE")},
		api: api.Config{
			PollTimeout:  duration("ESTAFET_POLL_TIMEOUT"),
			PollInterval: duration("ESTAFET_POLL_INTERVAL"),
		},
		timer: timer.Config{Interval: duration("ESTAFET_SCAN_INTERVAL")},
	}
	for key := range strings.SplitSeq(os.Getenv("ESTAFET_API_KEYS"), ",") {
		if key = strings.TrimSpace(key); key != "" {
			cfg.api.APIKeys = append(cfg.api.APIKeys, key)
		}
	}
	if cfg.databaseURL == "" {
		errs = append(errs, errors.New("ESTAFET_DATABASE_URL is not set"))
	}
	return cfg, errors.Join(errs...)
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func migrate(ctx context.Context) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	s, err := store.Open(ctx, cfg.databaseURL, 2)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Migrate(ctx)
}

func serve(ctx context.Context, log *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if len(cfg.api.APIKeys) == 0 {
		return errors.New("ESTAFET_API_KEYS is not set: the server does not start without authentication")
	}
	stopTracing, err := telemetry.Start(ctx)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := stopTracing(flushCtx); err != nil {
			log.Warn("some traces were not exported", "error", err)
		}
	}()
	s, err := store.Open(ctx, cfg.databaseURL, cfg.dbMaxConns)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := waitForDatabase(ctx, s, log); err != nil {
		return err
	}
	if cfg.metricsListen != "" {
		registry := prometheus.NewRegistry()
		m := metrics.New(registry)
		metrics.RegisterStore(registry, s)
		cfg.engine.Metrics, cfg.api.Metrics = m, m
		stopMetrics, err := serveMetrics(cfg.metricsListen, registry, log)
		if err != nil {
			return err
		}
		defer stopMetrics()
	}

	e := engine.New(s, cfg.engine)
	hub := api.NewHub()
	server := api.New(e, hub, cfg.api, log)
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.listen, err)
	}

	background, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()
	go listen(background, s, hub, log)
	loopsDone := make(chan struct{})
	go func() {
		timer.Run(background, e, cfg.timer, log)
		close(loopsDone)
	}()

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.GRPC().Serve(listener) }()
	log.Info("estafet is ready", "listen", listener.Addr().String())

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	server.Shutdown(shutdownCtx)
	stopBackground()
	<-loopsDone
	return nil
}

// serveMetrics answers GET /metrics on an address of its own, which does not need to be public.
func serveMetrics(address string, registry *prometheus.Registry, log *slog.Logger) (stop func(), err error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("metrics: listen on %s: %w", address, err)
	}
	mux := http.NewServeMux()
	// If the database is down, the numbers that do not come from it are still there.
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError}))
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics endpoint stopped", "error", err)
		}
	}()
	log.Info("metrics are ready", "listen", listener.Addr().String())
	return func() { _ = server.Close() }, nil
}

// waitForDatabase retries until PostgreSQL answers and the schema is up to date. PostgreSQL may start later than we do.
func waitForDatabase(ctx context.Context, s *store.Store, log *slog.Logger) error {
	for {
		err := s.Migrate(ctx)
		if err == nil || !store.IsUnavailable(err) {
			return err
		}
		log.Warn("waiting for the database", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// listen forwards notifications from PostgreSQL to waiting calls, and reconnects when the connection breaks.
func listen(ctx context.Context, s *store.Store, hub *api.Hub, log *slog.Logger) {
	for ctx.Err() == nil {
		err := s.Listen(ctx, hub.WakeEverything, func(key string) {
			if strings.HasPrefix(key, "run:") {
				hub.WakeAll(key)
			} else {
				hub.WakeOne(key)
			}
		})
		if ctx.Err() != nil {
			return
		}
		log.Warn("notifications interrupted, polling continues", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func healthcheck(ctx context.Context) error {
	address := envOr("ESTAFET_LISTEN", ":7233")
	if strings.HasPrefix(address, ":") {
		address = "localhost" + address
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		return fmt.Errorf("server reports %s", resp.Status)
	}
	return nil
}
