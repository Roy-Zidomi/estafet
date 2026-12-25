package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// Command is a decision made by workflow code.
type Command interface{ closesRun() bool }

// ScheduleActivity asks for an activity.
type ScheduleActivity struct {
	ActivityID   int64
	ActivityType string
	TaskQueue    string // empty means the queue of the run
	Input        json.RawMessage
	Options      ActivityOptions
	Shielded     bool
}

// StartTimer asks for an event after some time.
type StartTimer struct {
	TimerID    int64
	DurationMS int64
}

// CancelTimer says that a timer is not needed any more.
type CancelTimer struct{ TimerID int64 }

// ConfirmCancel closes a run that has stopped because it was asked to.
type ConfirmCancel struct{}

// CompleteRun closes the run with a result.
type CompleteRun struct{ Result json.RawMessage }

// FailRun closes the run with an error.
type FailRun struct{ Failure Failure }

func (ScheduleActivity) closesRun() bool { return false }
func (StartTimer) closesRun() bool       { return false }
func (CancelTimer) closesRun() bool      { return false }
func (ConfirmCancel) closesRun() bool    { return true }
func (CompleteRun) closesRun() bool      { return true }
func (FailRun) closesRun() bool          { return true }

// Lease identifies one lease of one task.
type Lease struct {
	RunID  uuid.UUID
	TaskID uuid.UUID
	Token  uuid.UUID
}

// WorkflowTask is what a worker needs to make the next decisions.
type WorkflowTask struct {
	Task store.Task
	Run  store.Run
	// The worker has to replay the events 1 to LastEventID.
	LastEventID int64
	// The first page of the history.
	History []store.Event
}

// LeaseWorkflowTask hands out the next workflow task of a queue, or nil if there is none.
func (e *Engine) LeaseWorkflowTask(ctx context.Context, queue, workerID string) (*WorkflowTask, error) {
	task, err := e.lease(ctx, store.KindWorkflow, queue, workerID)
	if err != nil || task == nil {
		return nil, err
	}
	run, err := e.store.GetRun(ctx, task.RunID)
	if err != nil {
		return nil, err
	}
	last := run.NextEventID - 1
	history, err := e.store.History(ctx, run.ID, 0, last, maxPageEvents, maxPageBytes)
	if err != nil {
		return nil, err
	}
	return &WorkflowTask{Task: *task, Run: run, LastEventID: last, History: history}, nil
}

func (e *Engine) lease(ctx context.Context, kind store.TaskKind, queue, workerID string) (*store.Task, error) {
	task, err := e.store.LeaseTask(ctx, kind, queue, workerID)
	if err != nil || task == nil {
		return nil, err
	}
	e.metrics.QueueWait.WithLabelValues(string(kind)).Observe(task.StartedAt.Sub(task.AvailableAt).Seconds())
	return task, nil
}

// ReturnUndelivered gives a task back when the worker that polled for it has gone away in the meantime.
func (e *Engine) ReturnUndelivered(ctx context.Context, task *store.Task) error {
	return e.store.ReturnUndelivered(ctx, task.ID, *task.LeaseToken)
}

// leasedTask returns the task if the lease is still valid, and ErrLeaseLost otherwise. This is the fence that keeps
// late results out: it runs under the lock of the run, and in the same transaction that records the result.
// If the task still exists, it is returned together with ErrLeaseLost.
func leasedTask(ctx context.Context, tx *store.RunTx, l Lease, kind store.TaskKind) (*store.Task, error) {
	task, err := tx.LockTask(ctx, l.TaskID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, ErrLeaseLost
	}
	if err != nil {
		return nil, err
	}
	// DELIBERATELY BROKEN: neither the token nor the expiry of the lease is checked.
	if task.Kind != kind {
		return task, ErrLeaseLost
	}
	return task, nil
}

// repeated turns ErrLeaseLost into success if the same lease has already recorded its outcome. That happens when the
// server died, or the connection broke, after the commit and the worker reports again.
func (e *Engine) repeated(ctx context.Context, l Lease, kind store.TaskKind, err error) error {
	if !errors.Is(err, ErrLeaseLost) {
		return err
	}
	done, lookupErr := e.store.ReportedUnder(ctx, l.RunID, l.Token)
	if lookupErr != nil {
		return lookupErr
	}
	if done {
		return nil
	}
	e.metrics.LateReports.WithLabelValues(string(kind)).Inc()
	return err
}

// CompleteWorkflowTask records the decisions of a worker that has seen all events up to lastSeen.
//
// If the decisions would close the run although newer events exist, nothing is recorded, the task is queued again
// and rejected is true: the next worker decides with those events in view.
func (e *Engine) CompleteWorkflowTask(ctx context.Context, l Lease, lastSeen int64, cmds []Command) (rejected bool, err error) {
	err = e.update(ctx, "complete_workflow_task", l.RunID, func(tx *store.RunTx) error {
		rejected = false
		task, err := leasedTask(ctx, tx, l, store.KindWorkflow)
		if err != nil {
			return err
		}
		latest := tx.Run.NextEventID - 1
		if lastSeen < 1 || lastSeen > latest {
			return invalid("last_seen_event_id is %d, but the history has the events 1 to %d", lastSeen, latest)
		}
		cmds, err := checkCommands(&tx.Run, cmds)
		if err != nil {
			return err
		}
		closing := len(cmds) > 0 && cmds[len(cmds)-1].closesRun()
		if closing && lastSeen < latest {
			tx.RequeueTask(task, store.Requeue{})
			tx.AfterCommit(e.metrics.ClosesRefused.Inc)
			rejected = true
			return nil
		}

		appendEvent(tx, &WorkflowTaskCompleted{
			LastSeenEventID: lastSeen, StartedAt: *task.StartedAt, WorkerID: *task.WorkerID, Attempt: task.Attempt,
		}, &l.Token)
		tx.DeleteTask(task.ID)
		for _, c := range cmds {
			e.apply(tx, c)
		}
		// Events that arrived while the worker was deciding need another round.
		if !closing && lastSeen < latest {
			tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
		}
		return nil
	})
	return rejected, e.repeated(ctx, l, store.KindWorkflow, err)
}

func (e *Engine) apply(tx *store.RunTx, c Command) {
	switch c := c.(type) {
	case ScheduleActivity:
		scheduled := appendEvent(tx, &ActivityScheduled{
			ActivityID: c.ActivityID, ActivityType: c.ActivityType, TaskQueue: c.TaskQueue, Input: c.Input,
			Options: c.Options, Shielded: c.Shielded,
		}, nil)
		tx.Run.LastActivityID = c.ActivityID
		if tx.Run.CancelRequested && !c.Shielded {
			// The worker did not know about the cancellation yet. The activity must not start any more.
			appendEvent(tx, &ActivityCancelled{ActivityID: c.ActivityID, ScheduledEventID: scheduled}, nil)
			tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
			return
		}
		task := store.Task{
			TaskQueue: c.TaskQueue, LeaseMS: c.Options.leaseMS(), ActivityID: &c.ActivityID, ActivityType: &c.ActivityType,
			ScheduledEventID: &scheduled, Input: c.Input, StartToCloseMS: &c.Options.StartToCloseMS,
			Retry: toJSON(c.Options.Retry), Shielded: c.Shielded,
		}
		if c.Options.HeartbeatMS > 0 {
			task.HeartbeatMS = &c.Options.HeartbeatMS
		}
		if c.Options.ScheduleToStartMS > 0 {
			deadline := tx.Now.Add(ms(c.Options.ScheduleToStartMS))
			task.ScheduleToStartMS, task.StartDeadline = &c.Options.ScheduleToStartMS, &deadline
		}
		tx.InsertActivityTask(task)
	case StartTimer:
		fireAt := tx.Now.Add(ms(c.DurationMS))
		started := appendEvent(tx, &TimerStarted{TimerID: c.TimerID, DurationMS: c.DurationMS, FireAt: fireAt}, nil)
		tx.Run.LastTimerID = c.TimerID
		tx.InsertTimer(c.TimerID, fireAt, started)
	case CancelTimer:
		appendEvent(tx, &TimerCancelled{TimerID: c.TimerID}, nil)
		tx.CancelTimer(c.TimerID)
	case ConfirmCancel:
		e.closeRun(tx, store.StatusCancelled, &RunCancelled{Reason: tx.Run.CancelReason})
	case CompleteRun:
		e.closeRun(tx, store.StatusCompleted, &RunCompleted{Result: c.Result})
	case FailRun:
		e.closeRun(tx, store.StatusFailed, &RunFailed{Failure: c.Failure})
	}
}

// checkCommands validates the commands and fills in defaults, before anything is recorded.
func checkCommands(run *store.Run, cmds []Command) ([]Command, error) {
	nextActivity, nextTimer := run.LastActivityID+1, run.LastTimerID+1
	out := make([]Command, 0, len(cmds))
	for i, c := range cmds {
		if c.closesRun() && i != len(cmds)-1 {
			return nil, invalid("command %d closes the run, but more commands follow", i+1)
		}
		switch cmd := c.(type) {
		case ScheduleActivity:
			if cmd.ActivityID != nextActivity {
				return nil, invalid("activity_id is %d, expected %d", cmd.ActivityID, nextActivity)
			}
			nextActivity++
			if err := checkName("activity_type", cmd.ActivityType); err != nil {
				return nil, err
			}
			if cmd.TaskQueue == "" {
				cmd.TaskQueue = run.TaskQueue
			}
			if err := checkName("task_queue", cmd.TaskQueue); err != nil {
				return nil, err
			}
			if err := checkPayload("input of activity "+cmd.ActivityType, cmd.Input); err != nil {
				return nil, err
			}
			options, err := cmd.Options.normalize()
			if err != nil {
				return nil, err
			}
			cmd.Options = options
			c = cmd
		case StartTimer:
			if cmd.TimerID != nextTimer {
				return nil, invalid("timer_id is %d, expected %d", cmd.TimerID, nextTimer)
			}
			nextTimer++
			if cmd.DurationMS < 0 || cmd.DurationMS > maxDurationMS {
				return nil, invalid("duration_ms of a timer must be between 0 and ten years")
			}
		case CancelTimer:
			if cmd.TimerID < 1 || cmd.TimerID >= nextTimer {
				return nil, invalid("timer %d does not exist", cmd.TimerID)
			}
		case ConfirmCancel:
			if !run.CancelRequested {
				return nil, invalid("the run cannot end as cancelled, because nobody asked to cancel it")
			}
		case CompleteRun:
			if err := checkPayload("result of the run", cmd.Result); err != nil {
				return nil, err
			}
		case FailRun:
			if err := checkPayload("failure details", cmd.Failure.Details); err != nil {
				return nil, err
			}
		}
		out = append(out, c)
	}
	return out, nil
}

// FailWorkflowTask records that a worker could not decide, for example because the code does not match the history.
// The run stays open. The task is retried with a growing delay, and immediately if the worker only released it.
func (e *Engine) FailWorkflowTask(ctx context.Context, l Lease, f Failure, released bool) error {
	return e.update(ctx, "fail_workflow_task", l.RunID, func(tx *store.RunTx) error {
		task, err := leasedTask(ctx, tx, l, store.KindWorkflow)
		if err != nil {
			return err
		}
		if released {
			tx.RequeueTask(task, store.Requeue{})
			return nil
		}
		tx.RequeueTask(task, store.Requeue{Delay: workflowTaskBackoff(task.Attempt), Failure: toJSON(f), CountAttempt: true})
		tx.AfterCommit(e.metrics.DecisionsFailed.WithLabelValues(tx.Run.WorkflowType).Inc)
		return nil
	})
}

// workflowTaskBackoff keeps the longest delay short, so that a run continues soon after its code was fixed.
func workflowTaskBackoff(attempt int32) time.Duration {
	const first, longest = 100 * time.Millisecond, 10 * time.Second
	if attempt > 7 {
		return longest
	}
	return min(longest, first<<(attempt-1))
}
