package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// ReapExpiredLeases takes tasks away from workers that did not report in time. It returns the number of tasks handled.
// All servers call it at the same time: the run lock and the second look at the task make sure that only one succeeds.
func (e *Engine) ReapExpiredLeases(ctx context.Context, limit int) (int, error) {
	refs, err := e.store.ExpiredLeases(ctx, limit)
	if err != nil {
		return 0, err
	}
	handled := 0
	for _, ref := range refs {
		err := e.update(ctx, "reap_lease", ref.RunID, func(tx *store.RunTx) error {
			task, err := tx.LockTask(ctx, ref.ID)
			if errors.Is(err, store.ErrNotFound) {
				return nil // finished in the meantime
			}
			if err != nil {
				return err
			}
			if task.LeaseToken == nil || tx.Now.Before(*task.LeaseExpiresAt) {
				return nil // another server was faster, or a heartbeat arrived
			}
			handled++
			if task.Kind == store.KindWorkflow {
				tx.RequeueTask(task, store.Requeue{CountAttempt: true})
				return nil
			}
			_, err = e.failAttempt(tx, task, timeoutFailure(task, tx.Now), nil)
			return err
		})
		if err != nil && !errors.Is(err, ErrRunClosed) && !errors.Is(err, store.ErrNotFound) {
			return handled, err
		}
	}
	return handled, nil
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
