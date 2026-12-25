package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// sweepConcurrency is how many rows of one scan a server handles at the same time.
const sweepConcurrency = 4

// sweep handles the rows that a scan has found and returns how many of them needed something. All servers do this at the
// same time, often with the same rows. The run lock and a second look at the row make sure that only one succeeds; the
// random order makes sure that they do not wait for each other all the time.
//
// One row that cannot be handled does not keep the others from being handled.
func sweep[T any](ctx context.Context, rows []T, handle func(ctx context.Context, row T) (bool, error)) (int, error) {
	rand.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	var (
		handled atomic.Int64
		wg      sync.WaitGroup
		mu      sync.Mutex
		errs    []error
		next    = make(chan T)
	)
	for range min(sweepConcurrency, len(rows)) {
		wg.Go(func() {
			for row := range next {
				done, err := handle(ctx, row)
				if done {
					handled.Add(1)
				}
				if err != nil && !errors.Is(err, ErrRunClosed) && !errors.Is(err, store.ErrNotFound) {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}
		})
	}
	for _, row := range rows {
		mu.Lock()
		stop := ctx.Err() != nil || (len(errs) > 0 && store.IsUnavailable(errs[len(errs)-1]))
		mu.Unlock()
		if stop {
			break
		}
		next <- row
	}
	close(next)
	wg.Wait()
	return int(handled.Load()), errors.Join(errs...)
}

// sweepTasks is a sweep over tasks. fn runs with the run and the task locked, and reports whether it changed anything.
func (e *Engine) sweepTasks(ctx context.Context, op string, refs []store.TaskRef,
	fn func(tx *store.RunTx, task *store.Task) (bool, error),
) (int, error) {
	return sweep(ctx, refs, func(ctx context.Context, ref store.TaskRef) (done bool, err error) {
		err = e.update(ctx, op, ref.RunID, func(tx *store.RunTx) error {
			task, err := tx.LockTask(ctx, ref.ID)
			if errors.Is(err, store.ErrNotFound) {
				return nil // finished in the meantime
			}
			if err != nil {
				return err
			}
			done, err = fn(tx, task)
			return err
		})
		return done && err == nil, err
	})
}

// ReapExpiredLeases takes tasks away from workers that did not report in time. It returns the number of tasks handled.
func (e *Engine) ReapExpiredLeases(ctx context.Context, limit int) (int, error) {
	refs, err := e.store.ExpiredLeases(ctx, limit)
	if err != nil {
		return 0, err
	}
	return e.sweepTasks(ctx, "reap_lease", refs, func(tx *store.RunTx, task *store.Task) (bool, error) {
		if task.LeaseToken == nil || tx.Now.Before(*task.LeaseExpiresAt) {
			return false, nil // another server was faster, or a heartbeat arrived
		}
		tx.AfterCommit(e.metrics.LeasesExpired.WithLabelValues(string(task.Kind)).Inc)
		if task.Kind == store.KindWorkflow {
			tx.RequeueTask(task, store.Requeue{CountAttempt: true})
			return true, nil
		}
		e.countAttempt(tx, task, "timeout")
		_, err := e.failAttempt(tx, task, timeoutFailure(task, tx.Now), nil)
		return true, err
	})
}

func timeoutFailure(task *store.Task, now time.Time) Failure {
	kind, limit := TimeoutStartToClose, *task.StartToCloseMS
	if task.HeartbeatMS != nil && now.Before(task.StartedAt.Add(ms(*task.StartToCloseMS))) {
		kind, limit = TimeoutHeartbeat, *task.HeartbeatMS
	}
	return Failure{
		Type:    FailureTimeout,
		Timeout: kind,
		Message: fmt.Sprintf("attempt %d exceeded the %s timeout of %s; worker %s did not report in time",
			task.Attempt, kind, ms(limit), *task.WorkerID),
	}
}

// FireTimers records the timers whose time has come. It returns the number of timers handled.
func (e *Engine) FireTimers(ctx context.Context, limit int) (int, error) {
	due, err := e.store.DueTimers(ctx, limit)
	if err != nil {
		return 0, err
	}
	return sweep(ctx, due, func(ctx context.Context, ref store.Timer) (fired bool, err error) {
		err = e.update(ctx, "fire_timer", ref.RunID, func(tx *store.RunTx) error {
			timer, err := tx.PendingTimer(ctx, ref.TimerID)
			if errors.Is(err, store.ErrNotFound) {
				return nil // another server was faster, or the run does not need it any more
			}
			// Never early: the time is compared once more with the clock of this transaction.
			if err != nil || tx.Now.Before(timer.FireAt) {
				return err
			}
			appendEvent(tx, &TimerFired{TimerID: timer.TimerID, StartedEventID: timer.StartedEventID}, nil)
			tx.MarkTimerFired(timer.TimerID)
			tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
			tx.AfterCommit(func() { e.metrics.TimerLag.Observe(tx.Now.Sub(timer.FireAt).Seconds()) })
			fired = true
			return nil
		})
		return fired && err == nil, err
	})
}

// FailMissedStarts ends activities that no worker has picked up within their schedule-to-start timeout. There is no
// retry: another attempt would wait in the same queue. It returns the number of activities handled.
func (e *Engine) FailMissedStarts(ctx context.Context, limit int) (int, error) {
	refs, err := e.store.MissedStarts(ctx, limit)
	if err != nil {
		return 0, err
	}
	return e.sweepTasks(ctx, "fail_missed_start", refs, func(tx *store.RunTx, task *store.Task) (bool, error) {
		if task.LeaseToken != nil || task.StartDeadline == nil || tx.Now.Before(*task.StartDeadline) {
			return false, nil // a worker was faster, or the activity waits for another attempt
		}
		e.failActivity(tx, task, Failure{
			Type:    FailureTimeout,
			Timeout: TimeoutScheduleToStart,
			Message: fmt.Sprintf("no worker of the queue %q started attempt %d within the scheduleToStart timeout of %s",
				task.TaskQueue, task.Attempt, ms(*task.ScheduleToStartMS)),
		}, task.Attempt-1, nil)
		return true, nil
	})
}
