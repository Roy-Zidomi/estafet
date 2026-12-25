package api

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
)

// reasonKey is the metadata entry that lets clients tell errors apart without parsing messages.
const reasonKey = "estafet-reason"

// errorInterceptor turns errors of the engine into gRPC status codes.
func errorInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err == nil {
			return resp, nil
		}
		if _, ok := status.FromError(err); ok {
			return nil, err // from another interceptor
		}
		code, reason := classify(ctx, err)
		if reason != "" {
			_ = grpc.SetTrailer(ctx, metadata.Pairs(reasonKey, reason))
		}
		message := err.Error()
		switch code {
		case codes.Internal:
			// The details go to the log and not to the client.
			log.ErrorContext(ctx, "internal error", "method", info.FullMethod, "error", err)
			message = "internal error, see the server log"
		case codes.Unavailable:
			log.WarnContext(ctx, "database unavailable", "method", info.FullMethod, "error", err)
			message = "the database is not available, try again"
		}
		return nil, status.Error(code, message)
	}
}

func classify(ctx context.Context, err error) (code codes.Code, reason string) {
	var invalid *engine.InvalidError
	switch {
	case errors.As(err, &invalid):
		return codes.InvalidArgument, "INVALID"
	case errors.Is(err, engine.ErrNotFound):
		return codes.NotFound, "RUN_NOT_FOUND"
	case errors.Is(err, engine.ErrRunClosed):
		return codes.FailedPrecondition, "RUN_CLOSED"
	case errors.Is(err, engine.ErrLeaseLost):
		return codes.Aborted, "LEASE_LOST"
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Code(), ""
	case store.IsUnavailable(err):
		return codes.Unavailable, ""
	default:
		return codes.Internal, ""
	}
}
