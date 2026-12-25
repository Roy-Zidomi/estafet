package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// ActivityTask is what a worker needs to run one attempt of an activity.
type ActivityTask struct {
	Task store.Task
	Run  store.Run
}

// IdempotencyKey is the same for every attempt of an activity.
func (t *ActivityTask) IdempotencyKey() string {
	return fmt.Sprintf("%s:%d", t.Task.RunID, *t.Task.ActivityID)
}

// LeaseActivityTask hands out the next activity task of a queue, or nil if there is none.
func (e *Engine) LeaseActivityTask(ctx context.Context, queue, workerID string) (*ActivityTask, error) {
	task, err := e.store.LeaseTask(ctx, store.KindActivity, queue, workerID)
	if err != nil || task == nil {
		return nil, err
	}
	run, err := e.store.GetRun(ctx, task.RunID)
	if err != nil {
		return nil, err
	}
	return &ActivityTask{Task: *task, Run: run}, nil
}

// CompleteActivityTask records the result of an activity.
func (e *Engine) CompleteActivityTask(ctx context.Context, l Lease, result json.RawMessage) error {
	if err := checkPayload("result", result); err != nil {
		return err
	}
	err := e.update(ctx, "complete_activity_task", l.RunID, func(tx *store.RunTx) error {
		task, err := leasedTask(ctx, tx, l, store.KindActivity)
		if err != nil {
			return err
		}
		appendEvent(tx, &ActivityCompleted{
			ActivityID: *task.ActivityID, ScheduledEventID: *task.ScheduledEventID, Result: result,
			Attempt: task.Attempt, WorkerID: *task.WorkerID,
		}, &l.Token)
		tx.DeleteTask(task.ID)
		tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
		return nil
	})
	return e.repeated(ctx, l, err)
}

// FailActivityTask records a failed attempt. The activity is retried if its policy allows it.
func (e *Engine) FailActivityTask(ctx context.Context, l Lease, f Failure) (willRetry bool, err error) {
	if err := checkPayload("failure details", f.Details); err != nil {
		return false, err
	}
	err = e.update(ctx, "fail_activity_task", l.RunID, func(tx *store.RunTx) error {
		task, err := leasedTask(ctx, tx, l, store.KindActivity)
		if errors.Is(err, ErrLeaseLost) && task != nil && task.PreviousLeaseToken != nil && *task.PreviousLeaseToken == l.Token {
			willRetry = true // this lease has already reported its failure, and the retry is scheduled
			return nil
		}
		if err != nil {
			return err
		}
		willRetry, err = e.failAttempt(tx, task, f, &l.Token)
		return err
	})
	return willRetry, e.repeated(ctx, l, err)
}

// failAttempt schedules the next attempt, or records that the activity has failed for good.
func (e *Engine) failAttempt(tx *store.RunTx, task *store.Task, f Failure, lease *uuid.UUID) (willRetry bool, err error) {
	options, err := TaskOptions(task)
	if err != nil {
		return false, err
	}
	if delay, retry := options.Retry.Next(task.Attempt, f, e.random()); retry {
		tx.RequeueTask(task, store.Requeue{Delay: delay, Failure: toJSON(f), CountAttempt: true, Reported: lease != nil})
		return true, nil
	}
	failed := &ActivityFailed{
		ActivityID: *task.ActivityID, ScheduledEventID: *task.ScheduledEventID, Failure: f, Attempt: task.Attempt,
	}
	if task.WorkerID != nil {
		failed.WorkerID = *task.WorkerID
	}
	appendEvent(tx, failed, lease)
	tx.DeleteTask(task.ID)
	tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
	return false, nil
}

// TaskOptions reads the limits and the retry policy from the row of an activity task.
func TaskOptions(t *store.Task) (ActivityOptions, error) {
	o := ActivityOptions{StartToCloseMS: *t.StartToCloseMS}
	if t.ScheduleToStartMS != nil {
		o.ScheduleToStartMS = *t.ScheduleToStartMS
	}
	if t.HeartbeatMS != nil {
		o.HeartbeatMS = *t.HeartbeatMS
	}
	if err := json.Unmarshal(t.Retry, &o.Retry); err != nil {
		return o, fmt.Errorf("task %s: stored retry policy: %w", t.ID, err)
	}
	return o, nil
}
