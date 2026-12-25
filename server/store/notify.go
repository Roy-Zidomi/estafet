package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// NotifyChannel is the PostgreSQL channel that servers listen on.
const NotifyChannel = "estafet"

// WakeKey names the long polls that wait for tasks of one kind in one queue.
func WakeKey(kind TaskKind, queue string) string { return string(kind) + ":" + queue }

// RunClosedKey names the calls that wait for a run to close.
func RunClosedKey(runID uuid.UUID) string { return "run:" + runID.String() }

// Listen calls onWake for every notification until the connection breaks or ctx ends.
// It calls onReady once the subscription is active: notifications sent before that moment were missed.
func (s *Store) Listen(ctx context.Context, onReady func(), onWake func(key string)) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	// Take the connection out of the pool: it would otherwise return there still subscribed.
	raw := conn.Hijack()
	defer func() { _ = raw.Close(context.WithoutCancel(ctx)) }()
	if _, err := raw.Exec(ctx, "LISTEN "+NotifyChannel); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	onReady()
	for {
		n, err := raw.WaitForNotification(ctx)
		if err != nil {
			return fmt.Errorf("listen: %w", err)
		}
		onWake(n.Payload)
	}
}
