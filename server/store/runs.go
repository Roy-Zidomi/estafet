package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// RunStatus is the state of a run.
type RunStatus string

// A run is running until it reaches one of the other three states, and then never changes again.
const (
	StatusRunning   RunStatus = "running"
	StatusCompleted RunStatus = "completed"
	StatusFailed    RunStatus = "failed"
	StatusCancelled RunStatus = "cancelled"
)

// Run is a row of the runs table.
type Run struct {
	ID              uuid.UUID       `db:"id"`
	WorkflowID      string          `db:"workflow_id"`
	WorkflowType    string          `db:"workflow_type"`
	TaskQueue       string          `db:"task_queue"`
	Status          RunStatus       `db:"status"`
	NextEventID     int64           `db:"next_event_id"`
	LastActivityID  int64           `db:"last_activity_id"`
	LastTimerID     int64           `db:"last_timer_id"`
	CancelRequested bool            `db:"cancel_requested"`
	CancelReason    string          `db:"cancel_reason"`
	Input           json.RawMessage `db:"input"`
	Result          json.RawMessage `db:"result"`
	Failure         json.RawMessage `db:"failure"`
	StartRequestID  string          `db:"start_request_id"`
	TraceContext    string          `db:"trace_context"`
	CreatedAt       time.Time       `db:"created_at"`
	ClosedAt        *time.Time      `db:"closed_at"`
}

const runColumns = `id, workflow_id, workflow_type, task_queue, status, next_event_id, last_activity_id, last_timer_id,
	cancel_requested, cancel_reason, input, result, failure, start_request_id, trace_context, created_at, closed_at`

// Event is a row of the history_events table.
type Event struct {
	RunID      uuid.UUID       `db:"run_id"`
	EventID    int64           `db:"event_id"`
	Type       string          `db:"type"`
	Payload    json.RawMessage `db:"payload"`
	LeaseToken *uuid.UUID      `db:"lease_token"`
	CreatedAt  time.Time       `db:"created_at"`
}

const eventColumns = `run_id, event_id, type, payload, lease_token, created_at`

// CreateRun inserts the run together with whatever fn records: its first event and its first workflow task.
//
// If the same request already created a run, or a run with the same workflow id is still open, nothing is inserted
// and that run is returned with created = false.
func (s *Store) CreateRun(ctx context.Context, run Run, fn func(tx *RunTx) error) (existing Run, created bool, err error) {
	for {
		var rtx *RunTx
		err = s.inTx(ctx, "start_run", func(tx pgx.Tx) error {
			created = false
			var now time.Time
			err := tx.QueryRow(ctx, `
				INSERT INTO runs (id, workflow_id, workflow_type, task_queue, status, next_event_id, input,
					start_request_id, trace_context, created_at)
				VALUES ($1, $2, $3, $4, 'running', 1, $5, $6, $7, clock_timestamp())
				ON CONFLICT DO NOTHING
				RETURNING created_at`,
				run.ID, run.WorkflowID, run.WorkflowType, run.TaskQueue, run.Input, run.StartRequestID, run.TraceContext,
			).Scan(&now)
			if errors.Is(err, pgx.ErrNoRows) {
				existing, err = s.findStarted(ctx, tx, run.WorkflowID, run.StartRequestID)
				return err
			}
			if err != nil {
				return fmt.Errorf("insert run: %w", err)
			}
			run.Status, run.NextEventID, run.CreatedAt = StatusRunning, 1, now
			rtx = &RunTx{Run: run, Now: now, tx: tx, wakes: map[string]struct{}{}}
			if err := fn(rtx); err != nil {
				return err
			}
			created, existing = true, rtx.Run
			return rtx.flush(ctx)
		})
		// The run that caused the conflict closed before it could be read. The workflow id is free now: try again.
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err == nil && created {
			rtx.committed()
		}
		return existing, created, err
	}
}

func (s *Store) findStarted(ctx context.Context, tx pgx.Tx, workflowID, requestID string) (Run, error) {
	rows, _ := tx.Query(ctx, "SELECT "+runColumns+` FROM runs
		WHERE workflow_id = $1 AND (start_request_id = $2 OR status = 'running')
		ORDER BY (start_request_id = $2) DESC LIMIT 1`, workflowID, requestID)
	run, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Run])
	if errors.Is(err, pgx.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	return run, err
}

// GetRun returns a run by id.
func (s *Store) GetRun(ctx context.Context, id uuid.UUID) (Run, error) {
	rows, _ := s.pool.Query(ctx, "SELECT "+runColumns+" FROM runs WHERE id = $1", id)
	return oneRun(rows)
}

// GetRunByWorkflowID returns the open run with this workflow id or, if none is open, the newest one.
func (s *Store) GetRunByWorkflowID(ctx context.Context, workflowID string) (Run, error) {
	rows, _ := s.pool.Query(ctx, "SELECT "+runColumns+` FROM runs WHERE workflow_id = $1
		ORDER BY (status = 'running') DESC, created_at DESC, id DESC LIMIT 1`, workflowID)
	return oneRun(rows)
}

func oneRun(rows pgx.Rows) (Run, error) {
	run, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Run])
	if errors.Is(err, pgx.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	if err != nil {
		return Run{}, fmt.Errorf("read run: %w", err)
	}
	return run, nil
}

// RunFilter selects runs. Zero values do not filter.
type RunFilter struct {
	Status        RunStatus
	WorkflowType  string
	WorkflowID    string
	CreatedAfter  time.Time
	CreatedBefore time.Time
}

// RunCursor points behind the last run of a page.
type RunCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// ListRuns returns runs, newest first, that come after the cursor.
func (s *Store) ListRuns(ctx context.Context, f RunFilter, after *RunCursor, limit int) ([]Run, error) {
	query := "SELECT " + runColumns + " FROM runs WHERE true"
	var args []any
	where := func(condition string, values ...any) {
		for _, v := range values {
			args = append(args, v)
			condition = replaceFirst(condition, "?", fmt.Sprintf("$%d", len(args)))
		}
		query += " AND " + condition
	}
	if f.Status != "" {
		where("status = ?", f.Status)
	}
	if f.WorkflowType != "" {
		where("workflow_type = ?", f.WorkflowType)
	}
	if f.WorkflowID != "" {
		where("workflow_id = ?", f.WorkflowID)
	}
	if !f.CreatedAfter.IsZero() {
		where("created_at >= ?", f.CreatedAfter)
	}
	if !f.CreatedBefore.IsZero() {
		where("created_at < ?", f.CreatedBefore)
	}
	if after != nil {
		where("(created_at, id) < (?, ?)", after.CreatedAt, after.ID)
	}
	args = append(args, limit)
	query += fmt.Sprintf(" ORDER BY created_at DESC, id DESC LIMIT $%d", len(args))

	rows, _ := s.pool.Query(ctx, query, args...)
	runs, err := pgx.CollectRows(rows, pgx.RowToStructByName[Run])
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return runs, nil
}

// History returns events with numbers above after and up to upTo, in order. The page ends early once it holds
// maxBytes of payload, but it always contains at least one event if there is one.
func (s *Store) History(ctx context.Context, runID uuid.UUID, after, upTo int64, maxEvents, maxBytes int) ([]Event, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+eventColumns+` FROM history_events
		WHERE run_id = $1 AND event_id > $2 AND event_id <= $3 ORDER BY event_id LIMIT $4`,
		runID, after, upTo, maxEvents)
	if err != nil {
		return nil, fmt.Errorf("read history: %w", err)
	}
	defer rows.Close()
	var events []Event
	size := 0
	for rows.Next() {
		event, err := pgx.RowToStructByName[Event](rows)
		if err != nil {
			return nil, fmt.Errorf("read history: %w", err)
		}
		size += len(event.Payload)
		if size > maxBytes && len(events) > 0 {
			break
		}
		events = append(events, event)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read history: %w", err)
	}
	return events, nil
}

// ReportedUnder tells whether the run has an event that was reported under this lease.
func (s *Store) ReportedUnder(ctx context.Context, runID, leaseToken uuid.UUID) (bool, error) {
	var found bool
	err := s.pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM history_events WHERE run_id = $1 AND lease_token = $2)", runID, leaseToken).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("look up lease: %w", err)
	}
	return found, nil
}
