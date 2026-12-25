// Package store is the only package that talks to PostgreSQL.
//
// Two rules keep it free of deadlocks:
//   - a transaction that changes a run locks the runs row before anything else (InRunTx);
//   - leasing a task locks only that task row, with SKIP LOCKED, and never waits.
//
// All leases and timers use the clock of PostgreSQL.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Roy-Zidomi/estafet/server/internal/failpoint"
)

// ErrNotFound means that the run or the task does not exist.
var ErrNotFound = errors.New("not found")

// Store gives access to the database.
type Store struct {
	pool   *pgxpool.Pool
	onWake func(key string)
}

// Open connects to PostgreSQL.
func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database url: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	// Notice a broken connection instead of waiting for TCP to give up.
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	return &Store{pool: pool, onWake: func(string) {}}, nil
}

// OnWake sets the function that is told after a commit what others may be waiting for, see RunTx.Wake. Call it before
// the store is used.
func (s *Store) OnWake(fn func(key string)) { s.onWake = fn }

// Close releases all connections.
func (s *Store) Close() { s.pool.Close() }

// Ping checks that the database answers.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Pool exposes the connection pool to tests and to the notification listener.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// IsUnavailable reports whether err means "the database could not do it right now", so that the caller may retry.
// It includes the case where the connection broke during COMMIT and the outcome is unknown.
func IsUnavailable(err error) bool {
	if err == nil || errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code[:2] {
		case "08", // connection exception
			"53", // insufficient resources
			"57", // operator intervention: shutdown, crash recovery, starting up
			"40": // serialization failure, deadlock
			return true
		}
		return false
	}
	var connectErr *pgconn.ConnectError
	return errors.As(err, &connectErr) || errors.Is(err, context.DeadlineExceeded) || pgconn.SafeToRetry(err) || isBrokenConn(err)
}

// RunTx is a transaction that holds the lock on one run. Changes are collected and written together at the end.
type RunTx struct {
	// Run is the locked row. Change it through the methods or directly; it is written back when the function returns.
	Run Run
	// Now is the time of PostgreSQL after the lock was granted. Everything recorded in this transaction uses it.
	Now time.Time

	tx     pgx.Tx
	before Run // as it was when the lock was granted
	writes pgx.Batch
	wakes  []string
	after  []func()
}

// AfterCommit registers a function that is called once everything in this transaction is stored.
func (t *RunTx) AfterCommit(fn func()) { t.after = append(t.after, fn) }

// Wake tells waiting long polls, once this transaction has committed, that there is something for them. Call it once for
// every task. It only saves time: if the message gets lost, every poll also looks again on its own.
//
// The message is not part of the transaction (ADR 0010).
func (t *RunTx) Wake(key string) { t.wakes = append(t.wakes, key) }

func (s *Store) committed(t *RunTx) {
	for _, fn := range t.after {
		fn()
	}
	for _, key := range t.wakes {
		s.onWake(key)
	}
}

// InRunTx locks the run, calls fn, and commits everything that fn recorded, or nothing if it returns an error.
// The name of the operation is used for failpoints and error messages.
func (s *Store) InRunTx(ctx context.Context, op string, runID uuid.UUID, fn func(tx *RunTx) error) error {
	rtx := &RunTx{}
	err := s.inTx(ctx, op, func(tx pgx.Tx) error {
		rtx.tx = tx
		if err := rtx.lock(ctx, runID); err != nil {
			return err
		}
		if err := fn(rtx); err != nil {
			return err
		}
		return rtx.flush(ctx)
	})
	if err == nil {
		s.committed(rtx)
	}
	return err
}

func (s *Store) inTx(ctx context.Context, op string, fn func(tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("%s: begin: %w", op, err)
	}
	// After a successful commit this is a no-op. It must also run when ctx is already cancelled.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := fn(tx); err != nil {
		return err
	}
	failpoint.Hit(op + ":before_commit")
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("%s: commit: %w", op, err)
	}
	failpoint.Hit(op + ":after_commit")
	return nil
}

func (t *RunTx) lock(ctx context.Context, runID uuid.UUID) error {
	var batch pgx.Batch
	batch.Queue("SELECT "+runColumns+" FROM runs WHERE id = $1 FOR UPDATE", runID).Query(func(rows pgx.Rows) error {
		run, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Run])
		t.Run, t.before = run, run
		return err
	})
	// A separate statement, because the lock above may have been waited for.
	batch.Queue("SELECT clock_timestamp()").QueryRow(func(row pgx.Row) error { return row.Scan(&t.Now) })
	err := t.tx.SendBatch(ctx, &batch).Close()
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lock run: %w", err)
	}
	return nil
}

// Append adds an event to the history and returns its number.
func (t *RunTx) Append(eventType string, payload []byte, lease *uuid.UUID) int64 {
	id := t.Run.NextEventID
	t.Run.NextEventID++
	t.writes.Queue(
		"INSERT INTO history_events (run_id, event_id, type, payload, lease_token, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
		t.Run.ID, id, eventType, payload, lease, t.Now)
	return id
}

func (t *RunTx) flush(ctx context.Context) error {
	r := &t.Run
	// Every change of a run adds an event. Without one, only a task was changed.
	if r.NextEventID != t.before.NextEventID {
		t.writes.Queue(`
			UPDATE runs SET next_event_id = $2, last_activity_id = $3, last_timer_id = $4, cancel_requested = $5,
				cancel_reason = $6, status = $7, result = $8, failure = $9, closed_at = $10
			WHERE id = $1`,
			r.ID, r.NextEventID, r.LastActivityID, r.LastTimerID, r.CancelRequested,
			r.CancelReason, r.Status, r.Result, r.Failure, r.ClosedAt)
	}
	if t.writes.Len() == 0 {
		return nil
	}
	if err := t.tx.SendBatch(ctx, &t.writes).Close(); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}
