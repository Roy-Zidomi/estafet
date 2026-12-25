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
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/Roy-Zidomi/estafet/server/api"
	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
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
	databaseURL string
	listen      string
	dbMaxConns  int32
	engine      engine.Config
	api         api.Config
	timer       timer.Config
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
		databaseURL: os.Getenv("ESTAFET_DATABASE_URL"),
		listen:      envOr("ESTAFET_LISTEN", ":7233"),
		dbMaxConns:  int32(integer("ESTAFET_DB_MAX_CONNS", 20)),
		engine:      engine.Config{WorkflowTaskLease: duration("ESTAFET_WORKFLOW_TASK_LEASE")},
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
	s, err := store.Open(ctx, cfg.databaseURL, cfg.dbMaxConns)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := waitForDatabase(ctx, s, log); err != nil {
		return err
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
