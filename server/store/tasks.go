package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Roy-Zidomi/estafet/server/internal/failpoint"
)

// TaskKind tells who has to do the work: workflow code or an activity.
type TaskKind string

// The two kinds of tasks.
const (
	KindWorkflow TaskKind = "workflow"
	KindActivity TaskKind = "activity"
)

// Task is a row of the tasks table.
type Task struct {
	ID          uuid.UUID       `db:"id"`
	RunID       uuid.UUID       `db:"run_id"`
	Kind        TaskKind        `db:"kind"`
	TaskQueue   string          `db:"task_queue"`
	AvailableAt time.Time       `db:"available_at"`
	Attempt     int32           `db:"attempt"`
	CreatedAt   time.Time       `db:"created_at"`
	LastFailure json.RawMessage `db:"last_failure"`

	WorkerID           *string    `db:"worker_id"`
	LeaseToken         *uuid.UUID `db:"lease_token"`
	LeaseExpiresAt     *time.Time `db:"lease_expires_at"`
	StartedAt          *time.Time `db:"started_at"`
	LeaseMS            int64      `db:"lease_ms"`
	PreviousLeaseToken *uuid.UUID `db:"previous_lease_token"`

	ActivityID        *int64          `db:"activity_id"`
	ActivityType      *string         `db:"activity_type"`
	ScheduledEventID  *int64          `db:"scheduled_event_id"`
	Input             json.RawMessage `db:"input"`
	StartToCloseMS    *int64          `db:"start_to_close_ms"`
	ScheduleToStartMS *int64          `db:"schedule_to_start_ms"`
	HeartbeatMS       *int64          `db:"heartbeat_ms"`
	Retry             json.RawMessage `db:"retry"`
	StartDeadline     *time.Time      `db:"start_deadline"`
	Shielded          bool            `db:"shielded"`
	CancelRequested   bool            `db:"cancel_requested"`
	HeartbeatDetails  json.RawMessage `db:"heartbeat_details"`
}

const taskColumns = `id, run_id, kind, task_queue, available_at, attempt, created_at, last_failure,
	worker_id, lease_token, lease_expires_at, started_at, lease_ms, previous_lease_token,
	activity_id, activity_type, scheduled_event_id, input, start_to_close_ms, schedule_to_start_ms, heartbeat_ms,
	retry, start_deadline, shielded, cancel_requested, heartbeat_details`

// HeldUnder reports whether token is the current lease of the task and has not expired at the given time.
func (t *Task) HeldUnder(token uuid.UUID, now time.Time) bool {
	return t.LeaseToken != nil && *t.LeaseToken == token && now.Before(*t.LeaseExpiresAt)
}

// LeaseTask hands the oldest available task of the queue to a worker, or returns nil if there is none.
// It does not lock the run: it takes one task row, skips rows that are locked, and never waits.
func (s *Store) LeaseTask(ctx context.Context, kind TaskKind, queue, workerID string) (*Task, error) {
	failpoint.Hit("lease_task:before_commit")
	rows, _ := s.pool.Query(ctx, `
		WITH next AS (
			SELECT id AS next_id FROM tasks
			WHERE kind = $1 AND task_queue = $2 AND lease_token IS NULL AND available_at <= now()
			ORDER BY available_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE tasks SET worker_id = $3, lease_token = $4, started_at = now(),
			lease_expires_at = now() + lease_ms * interval '1 millisecond'
		FROM next WHERE id = next_id
		RETURNING `+taskColumns, kind, queue, workerID, uuid.New())
	task, err := pgx.CollectExactlyOneRow(rows, pgx.RowToAddrOfStructByName[Task])
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lease task: %w", err)
	}
	failpoint.Hit("lease_task:after_commit")
	return task, nil
}

// Heartbeat is the answer to a heartbeat.
type Heartbeat struct {
	CancelRequested bool `db:"cancel_requested"`
	// Lease is how long the lease is valid from now on.
	Lease time.Duration `db:"lease"`
}

// Heartbeat extends the lease of an activity, but never beyond its start-to-close timeout. It returns ErrNotFound if
// the lease is not valid any more.
//
// It does not lock the run, because the history does not change. If the lease is being taken away at the same moment,
// the row lock decides who is first, and the second one sees what the first one did.
func (s *Store) Heartbeat(ctx context.Context, taskID, leaseToken uuid.UUID, details json.RawMessage) (Heartbeat, error) {
	failpoint.Hit("heartbeat:before_commit")
	rows, _ := s.pool.Query(ctx, `
		UPDATE tasks SET
			lease_expires_at = least(started_at + start_to_close_ms * interval '1 millisecond',
				clock_timestamp() + lease_ms * interval '1 millisecond'),
			heartbeat_details = coalesce($3, heartbeat_details)
		WHERE id = $1 AND lease_token = $2 AND kind = 'activity' AND lease_expires_at > clock_timestamp()
		RETURNING cancel_requested, lease_expires_at - clock_timestamp() AS lease`, taskID, leaseToken, details)
	h, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Heartbeat])
	if errors.Is(err, pgx.ErrNoRows) {
		return h, ErrNotFound
	}
	if err != nil {
		return h, fmt.Errorf("heartbeat: %w", err)
	}
	failpoint.Hit("heartbeat:after_commit")
	return h, nil
}

// ReturnUndelivered gives a leased task back because the worker that asked for it has gone away.
// The attempt is not counted: no worker has seen the task.
func (s *Store) ReturnUndelivered(ctx context.Context, taskID, leaseToken uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE tasks SET worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, started_at = NULL
		WHERE id = $1 AND lease_token = $2`, taskID, leaseToken)
	if err != nil {
		return fmt.Errorf("return task: %w", err)
	}
	return nil
}

// TaskRef names a task and its run.
type TaskRef struct {
	ID    uuid.UUID `db:"id"`
	RunID uuid.UUID `db:"run_id"`
}

// ExpiredLeases lists tasks whose lease has run out. The result is a hint: check again under the run lock.
func (s *Store) ExpiredLeases(ctx context.Context, limit int) ([]TaskRef, error) {
	return s.taskRefs(ctx, "list expired leases", `
		SELECT id, run_id FROM tasks WHERE lease_token IS NOT NULL AND lease_expires_at <= now()
		ORDER BY lease_expires_at LIMIT $1`, limit)
}

// MissedStarts lists activities that nobody has picked up in time. The result is a hint, as above.
func (s *Store) MissedStarts(ctx context.Context, limit int) ([]TaskRef, error) {
	return s.taskRefs(ctx, "list missed starts", `
		SELECT id, run_id FROM tasks WHERE lease_token IS NULL AND start_deadline <= now()
		ORDER BY start_deadline LIMIT $1`, limit)
}

func (s *Store) taskRefs(ctx context.Context, what, query string, args ...any) ([]TaskRef, error) {
	rows, _ := s.pool.Query(ctx, query, args...)
	refs, err := pgx.CollectRows(rows, pgx.RowToStructByName[TaskRef])
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return refs, nil
}

// QueueState describes the open tasks of one kind in one queue.
type QueueState struct {
	Kind      TaskKind `db:"kind"`
	TaskQueue string   `db:"task_queue"`
	// Ready tasks wait for a worker, delayed tasks for their next attempt, and leased tasks are being worked on.
	Ready   int64 `db:"ready"`
	Delayed int64 `db:"delayed"`
	Leased  int64 `db:"leased"`
	// OldestReady is how long the first ready task has been waiting.
	OldestReady time.Duration `db:"oldest_ready"`
}

// QueueStates summarises all open tasks.
func (s *Store) QueueStates(ctx context.Context) ([]QueueState, error) {
	rows, _ := s.pool.Query(ctx, `
		SELECT kind, task_queue,
			count(*) FILTER (WHERE lease_token IS NULL AND available_at <= now()) AS ready,
			count(*) FILTER (WHERE lease_token IS NULL AND available_at > now()) AS delayed,
			count(*) FILTER (WHERE lease_token IS NOT NULL) AS leased,
			coalesce(now() - min(available_at) FILTER (WHERE lease_token IS NULL AND available_at <= now()), interval '0') AS oldest_ready
		FROM tasks GROUP BY kind, task_queue`)
	states, err := pgx.CollectRows(rows, pgx.RowToStructByName[QueueState])
	if err != nil {
		return nil, fmt.Errorf("queue states: %w", err)
	}
	return states, nil
}

// OpenTasks lists the tasks of a run.
func (s *Store) OpenTasks(ctx context.Context, runID uuid.UUID) ([]Task, error) {
	rows, _ := s.pool.Query(ctx, "SELECT "+taskColumns+" FROM tasks WHERE run_id = $1 ORDER BY activity_id NULLS FIRST", runID)
	tasks, err := pgx.CollectRows(rows, pgx.RowToStructByName[Task])
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	return tasks, nil
}

// LockTask reads a task of this run and locks it. It returns ErrNotFound if the task is gone.
func (t *RunTx) LockTask(ctx context.Context, taskID uuid.UUID) (*Task, error) {
	rows, _ := t.tx.Query(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = $1 AND run_id = $2 FOR UPDATE", taskID, t.Run.ID)
	task, err := pgx.CollectExactlyOneRow(rows, pgx.RowToAddrOfStructByName[Task])
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock task: %w", err)
	}
	return task, nil
}

// LockCancellableTasks reads and locks the activities of the run that a cancellation applies to.
func (t *RunTx) LockCancellableTasks(ctx context.Context) ([]Task, error) {
	rows, _ := t.tx.Query(ctx, "SELECT "+taskColumns+` FROM tasks
		WHERE run_id = $1 AND kind = 'activity' AND NOT shielded ORDER BY activity_id FOR UPDATE`, t.Run.ID)
	tasks, err := pgx.CollectRows(rows, pgx.RowToStructByName[Task])
	if err != nil {
		return nil, fmt.Errorf("lock tasks: %w", err)
	}
	return tasks, nil
}

// RequestTaskCancel lets the worker that holds the task know with its next heartbeat that the run is cancelled.
func (t *RunTx) RequestTaskCancel(id uuid.UUID) {
	t.writes.Queue("UPDATE tasks SET cancel_requested = true WHERE id = $1", id)
}

// EnsureWorkflowTask queues a workflow task unless the run already has one. An existing task is enough: if it is
// still queued, the worker will read the new event; if it is leased, the server compares event numbers on completion.
func (t *RunTx) EnsureWorkflowTask(lease time.Duration) {
	t.writes.Queue(`
		INSERT INTO tasks (id, run_id, kind, task_queue, available_at, created_at, lease_ms)
		VALUES ($1, $2, 'workflow', $3, $4, $4, $5)
		ON CONFLICT (run_id) WHERE kind = 'workflow' DO NOTHING`,
		newID(), t.Run.ID, t.Run.TaskQueue, t.Now, lease.Milliseconds())
	t.Wake(WakeKey(KindWorkflow, t.Run.TaskQueue))
}

// InsertActivityTask queues an activity.
func (t *RunTx) InsertActivityTask(task Task) {
	t.writes.Queue(`
		INSERT INTO tasks (id, run_id, kind, task_queue, available_at, created_at, lease_ms, activity_id, activity_type,
			scheduled_event_id, input, start_to_close_ms, schedule_to_start_ms, heartbeat_ms, retry, start_deadline, shielded)
		VALUES ($1, $2, 'activity', $3, $4, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
		newID(), t.Run.ID, task.TaskQueue, t.Now, task.LeaseMS, task.ActivityID, task.ActivityType,
		task.ScheduledEventID, task.Input, task.StartToCloseMS, task.ScheduleToStartMS, task.HeartbeatMS, task.Retry,
		task.StartDeadline, task.Shielded)
	t.Wake(WakeKey(KindActivity, task.TaskQueue))
}

// DeleteTask removes a task whose outcome is recorded in this transaction.
func (t *RunTx) DeleteTask(id uuid.UUID) { t.writes.Queue("DELETE FROM tasks WHERE id = $1", id) }

// DeleteAllTasks removes all open work of the run. Used when the run closes.
func (t *RunTx) DeleteAllTasks() { t.writes.Queue("DELETE FROM tasks WHERE run_id = $1", t.Run.ID) }

// Requeue ends the current lease and makes the task available again after a delay.
type Requeue struct {
	Delay time.Duration
	// Failure explains why the previous attempt ended. Nil keeps the old value.
	Failure json.RawMessage
	// CountAttempt increases the attempt number.
	CountAttempt bool
	// Reported means that the holder of the lease reported the failure itself, so it may repeat the report.
	Reported bool
}

// RequeueTask puts a leased task back into its queue.
func (t *RunTx) RequeueTask(task *Task, r Requeue) {
	attempt := task.Attempt
	if r.CountAttempt {
		attempt++
	}
	if r.Failure == nil {
		r.Failure = task.LastFailure
	}
	availableAt := t.Now.Add(r.Delay)
	var startDeadline *time.Time
	if task.ScheduleToStartMS != nil {
		d := availableAt.Add(time.Duration(*task.ScheduleToStartMS) * time.Millisecond)
		startDeadline = &d
	}
	var previous *uuid.UUID
	if r.Reported {
		previous = task.LeaseToken
	}
	t.writes.Queue(`
		UPDATE tasks SET available_at = $2, attempt = $3, last_failure = $4, start_deadline = $5, previous_lease_token = $6,
			worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, started_at = NULL
		WHERE id = $1`, task.ID, availableAt, attempt, r.Failure, startDeadline, previous)
	if r.Delay <= 0 {
		t.Wake(WakeKey(task.Kind, task.TaskQueue))
	}
}

func newID() uuid.UUID { return uuid.Must(uuid.NewV7()) }

// NewID returns a time-ordered id, which keeps the indexes compact.
func NewID() uuid.UUID { return newID() }
