// Package api is the gRPC surface of the server.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/metrics"
)

// Config holds the settings of the gRPC server.
type Config struct {
	// APIKeys are the accepted keys. Several keys allow rotation without downtime.
	APIKeys []string
	// PollTimeout is how long a poll waits for work before it returns empty.
	PollTimeout time.Duration
	// PollInterval is how often a waiting call looks at the database when no notification arrives.
	PollInterval time.Duration
	Metrics      *metrics.Metrics
}

// Server is the gRPC server.
type Server struct {
	grpc     *grpc.Server
	health   *health.Server
	draining chan struct{}
}

// maxMessageBytes leaves room for several payloads of 1 MB in one message.
const maxMessageBytes = 16 << 20

// New creates the gRPC server. The hub must be told about commits and about the messages of other servers.
func New(e *engine.Engine, hub *Hub, cfg Config, log *slog.Logger, opts ...grpc.ServerOption) *Server {
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = 20 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.Discard()
	}
	s := &Server{health: health.NewServer(), draining: make(chan struct{})}
	opts = append([]grpc.ServerOption{
		grpc.ChainUnaryInterceptor(metricsInterceptor(cfg.Metrics), errorInterceptor(log), recoverInterceptor(log), authInterceptor(cfg.APIKeys)),
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(func(info *stats.RPCTagInfo) bool {
			return !isWaiting(info.FullMethodName)
		}))),
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
		// Notice clients behind a dead network, and allow clients to check for a dead server.
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 15 * time.Second, Timeout: 5 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
	}, opts...)
	s.grpc = grpc.NewServer(opts...)
	wait := waiting{hub: hub, timeout: cfg.PollTimeout, interval: cfg.PollInterval, draining: s.draining}
	pb.RegisterClientServiceServer(s.grpc, &clientService{engine: e, wait: wait})
	pb.RegisterWorkerServiceServer(s.grpc, &workerService{engine: e, wait: wait, log: log})
	grpc_health_v1.RegisterHealthServer(s.grpc, s.health)
	return s
}

// GRPC returns the underlying server, to serve a listener.
func (s *Server) GRPC() *grpc.Server { return s.grpc }

// Shutdown ends waiting polls, lets running calls finish, and gives up when ctx ends.
func (s *Server) Shutdown(ctx context.Context) {
	s.health.Shutdown()
	close(s.draining)
	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
	}
}

// isWaiting recognises calls that spend most of their time waiting. Their duration says nothing about the server.
func isWaiting(method string) bool {
	switch method {
	case pb.WorkerService_PollWorkflowTask_FullMethodName, pb.WorkerService_PollActivityTask_FullMethodName,
		pb.ClientService_WaitRun_FullMethodName:
		return true
	}
	return strings.HasPrefix(method, healthPrefix)
}

func metricsInterceptor(m *metrics.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if isWaiting(info.FullMethod) {
			return handler(ctx, req)
		}
		start := time.Now()
		resp, err := handler(ctx, req)
		method := info.FullMethod[strings.LastIndexByte(info.FullMethod, '/')+1:]
		m.RPCDuration.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

const healthPrefix = "/grpc.health.v1.Health/"

func authInterceptor(keys []string) grpc.UnaryServerInterceptor {
	// Comparing hashes makes the time independent of the length and the content of the key.
	hashes := make([][sha256.Size]byte, len(keys))
	for i, key := range keys {
		hashes[i] = sha256.Sum256([]byte(key))
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, healthPrefix) {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		for _, value := range md.Get("authorization") {
			key, found := strings.CutPrefix(value, "Bearer ")
			if !found {
				continue
			}
			given, ok := sha256.Sum256([]byte(key)), 0
			for _, known := range hashes {
				ok |= subtle.ConstantTimeCompare(given[:], known[:])
			}
			if ok == 1 {
				return handler(ctx, req)
			}
		}
		return nil, errUnauthenticated
	}
}

var errUnauthenticated = status.Error(codes.Unauthenticated, "missing or unknown API key")

func recoverInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if p := recover(); p != nil {
				log.ErrorContext(ctx, "panic", "method", info.FullMethod, "panic", p, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error, see the server log")
			}
		}()
		return handler(ctx, req)
	}
}

// waiting holds what a long poll needs.
type waiting struct {
	hub      *Hub
	timeout  time.Duration
	interval time.Duration
	draining chan struct{}
}

// until calls try until it is done, the timeout has passed, or the server shuts down. Between two calls it waits for
// a wake-up, but never longer than the interval.
func (w waiting) until(ctx context.Context, key string, timeout time.Duration, try func() (done bool, err error)) (err error) {
	sub := w.hub.subscribe(key)
	// Whether it was woken and has not looked yet, and whether it has found something.
	woken, done := false, false
	defer func() { sub.leave(woken, done) }()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if done, err = try(); done || err != nil {
			return err
		}
		woken = false
		// The jitter keeps pollers that started together from asking together forever.
		again := time.NewTimer(w.interval*3/4 + rand.N(w.interval/2))
		select {
		case <-sub.wake:
			woken = true
		case <-again.C:
		case <-deadline.C:
			again.Stop()
			return nil
		case <-w.draining:
			again.Stop()
			return nil
		case <-ctx.Done():
			again.Stop()
			return ctx.Err()
		}
		again.Stop()
	}
}
