package engine

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/store"
)

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// StartRequest describes a run to start.
type StartRequest struct {
	WorkflowID   string
	WorkflowType string
	TaskQueue    string
	Input        json.RawMessage
	// RequestID identifies this logical call. A retry with the same value returns the same run.
	RequestID    string
	TraceContext string
}

// StartRun creates a run, or returns the open run with the same workflow id. created is false in the second case.
func (e *Engine) StartRun(ctx context.Context, r StartRequest) (runID uuid.UUID, created bool, err error) {
	for _, f := range []struct{ name, value string }{
		{"workflow_id", r.WorkflowID}, {"workflow_type", r.WorkflowType}, {"task_queue", r.TaskQueue},
	} {
		if err := checkName(f.name, f.value); err != nil {
			return uuid.Nil, false, err
		}
	}
	if err := checkOptionalName("request_id", r.RequestID); err != nil {
		return uuid.Nil, false, err
	}
	if err := checkPayload("input", r.Input); err != nil {
		return uuid.Nil, false, err
	}
	if r.RequestID == "" {
		r.RequestID = uuid.NewString()
	}
	run, created, err := e.store.CreateRun(ctx, store.Run{
		ID:             store.NewID(),
		WorkflowID:     r.WorkflowID,
		WorkflowType:   r.WorkflowType,
		TaskQueue:      r.TaskQueue,
		Input:          r.Input,
		StartRequestID: r.RequestID,
		TraceContext:   r.TraceContext,
	}, func(tx *store.RunTx) error {
		appendEvent(tx, &RunStarted{
			WorkflowID: r.WorkflowID, WorkflowType: r.WorkflowType, TaskQueue: r.TaskQueue, Input: r.Input,
		}, nil)
		tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
		tx.AfterCommit(e.metrics.RunsStarted.WithLabelValues(r.WorkflowType).Inc)
		return nil
	})
	if err != nil {
		return uuid.Nil, false, err
	}
	// A retry of the call that created the run gets the same answer as the first time.
	return run.ID, created || run.StartRequestID == r.RequestID, nil
}

// RunRef names a run by its id, or by its workflow id: the open run or, if none is open, the newest one.
type RunRef struct {
	RunID      uuid.UUID
	WorkflowID string
}

// GetRun reads a run.
func (e *Engine) GetRun(ctx context.Context, ref RunRef) (store.Run, error) {
	if ref.WorkflowID != "" {
		return e.store.GetRunByWorkflowID(ctx, ref.WorkflowID)
	}
	return e.store.GetRun(ctx, ref.RunID)
}

// ListRuns lists runs, newest first.
func (e *Engine) ListRuns(ctx context.Context, f store.RunFilter, after *store.RunCursor, limit int) ([]store.Run, error) {
	return e.store.ListRuns(ctx, f, after, limit)
}

// Pages of history end after this many events or bytes of payload, whichever comes first.
const (
	maxPageEvents = 1000
	maxPageBytes  = 1 << 20
)

// History returns the events of a run after the given number, and whether there are more.
func (e *Engine) History(ctx context.Context, ref RunRef, after int64, limit int) (events []store.Event, more bool, err error) {
	run, err := e.GetRun(ctx, ref)
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 || limit > maxPageEvents {
		limit = maxPageEvents
	}
	// The run was read first, and events are written together with next_event_id. So all of these events are visible.
	last := run.NextEventID - 1
	events, err = e.store.History(ctx, run.ID, after, last, limit, maxPageBytes)
	if err != nil || len(events) == 0 {
		return nil, false, err
	}
	return events, events[len(events)-1].EventID < last, nil
}

// OpenTasks lists the work that a run is waiting for.
func (e *Engine) OpenTasks(ctx context.Context, runID uuid.UUID) ([]store.Task, error) {
	return e.store.OpenTasks(ctx, runID)
}

// PendingTimers lists the timers that a run is waiting for.
func (e *Engine) PendingTimers(ctx context.Context, runID uuid.UUID) ([]store.Timer, error) {
	return e.store.PendingTimers(ctx, runID)
}

func ms(d int64) time.Duration { return time.Duration(d) * time.Millisecond }
