package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Timer is a row of the timers table.
type Timer struct {
	RunID          uuid.UUID `db:"run_id"`
	TimerID        int64     `db:"timer_id"`
	FireAt         time.Time `db:"fire_at"`
	StartedEventID int64     `db:"started_event_id"`
}

const timerColumns = "run_id, timer_id, fire_at, started_event_id"

// DueTimers lists timers whose time has come. The result is a hint: check again under the run lock.
func (s *Store) DueTimers(ctx context.Context, limit int) ([]Timer, error) {
	return s.timers(ctx, "SELECT "+timerColumns+` FROM timers WHERE status = 'pending' AND fire_at <= now()
		ORDER BY fire_at LIMIT $1`, limit)
}

// PendingTimers lists the timers that a run is waiting for.
func (s *Store) PendingTimers(ctx context.Context, runID uuid.UUID) ([]Timer, error) {
	return s.timers(ctx, "SELECT "+timerColumns+" FROM timers WHERE run_id = $1 AND status = 'pending' ORDER BY fire_at", runID)
}

func (s *Store) timers(ctx context.Context, query string, args ...any) ([]Timer, error) {
	rows, _ := s.pool.Query(ctx, query, args...)
	timers, err := pgx.CollectRows(rows, pgx.RowToStructByName[Timer])
	if err != nil {
		return nil, fmt.Errorf("list timers: %w", err)
	}
	return timers, nil
}

// InsertTimer adds a pending timer.
func (t *RunTx) InsertTimer(timerID int64, fireAt time.Time, startedEventID int64) {
	t.writes.Queue("INSERT INTO timers (run_id, timer_id, fire_at, started_event_id) VALUES ($1, $2, $3, $4)",
		t.Run.ID, timerID, fireAt, startedEventID)
}

// PendingTimer reads a timer, or returns ErrNotFound if it has fired or was cancelled. No lock is needed: timers only
// change while their run is locked.
func (t *RunTx) PendingTimer(ctx context.Context, timerID int64) (Timer, error) {
	rows, _ := t.tx.Query(ctx, "SELECT "+timerColumns+" FROM timers WHERE run_id = $1 AND timer_id = $2 AND status = 'pending'",
		t.Run.ID, timerID)
	timer, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Timer])
	if errors.Is(err, pgx.ErrNoRows) {
		return timer, ErrNotFound
	}
	if err != nil {
		return timer, fmt.Errorf("read timer: %w", err)
	}
	return timer, nil
}

// MarkTimerFired remembers that the event of the timer is in the history.
func (t *RunTx) MarkTimerFired(timerID int64) { t.setTimer(timerID, "fired") }

// CancelTimer keeps a pending timer from firing. It does nothing if the timer has already fired.
func (t *RunTx) CancelTimer(timerID int64) { t.setTimer(timerID, "cancelled") }

func (t *RunTx) setTimer(timerID int64, status string) {
	t.writes.Queue("UPDATE timers SET status = $3 WHERE run_id = $1 AND timer_id = $2 AND status = 'pending'", t.Run.ID, timerID, status)
}

// CancelAllTimers is used when the run closes.
func (t *RunTx) CancelAllTimers() {
	t.writes.Queue("UPDATE timers SET status = 'cancelled' WHERE run_id = $1 AND status = 'pending'", t.Run.ID)
}

// SignalKnown tells whether a run with the same workflow id has already recorded this signal.
func (t *RunTx) SignalKnown(ctx context.Context, signalID string) (runID uuid.UUID, known bool, err error) {
	err = t.tx.QueryRow(ctx, `SELECT s.run_id FROM signals s JOIN runs r ON r.id = s.run_id
		WHERE r.workflow_id = $1 AND s.signal_id = $2 LIMIT 1`, t.Run.WorkflowID, signalID).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("look up signal: %w", err)
	}
	return runID, true, nil
}

// InsertSignal remembers the id of a signal that is recorded in this transaction.
func (t *RunTx) InsertSignal(signalID string, eventID int64) {
	t.writes.Queue("INSERT INTO signals (run_id, signal_id, event_id) VALUES ($1, $2, $3)", t.Run.ID, signalID, eventID)
}
