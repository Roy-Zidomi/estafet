package engine

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// maxReasonBytes limits the explanation of a cancellation.
const maxReasonBytes = 2000

// SignalRun records a message for an open run and returns the id of the run. A signal is identified by its id among all
// runs with the same workflow id. If it is already recorded, nothing happens and duplicate is true.
//
// The order of the checks matters: a repeated signal succeeds even after the run has closed, so that a sender that did
// not get the first answer does not conclude that its signal was refused.
func (e *Engine) SignalRun(ctx context.Context, ref RunRef, name, signalID string, payload json.RawMessage) (runID uuid.UUID, duplicate bool, err error) {
	if err := checkName("signal_name", name); err != nil {
		return uuid.Nil, false, err
	}
	if err := checkName("signal_id", signalID); err != nil {
		return uuid.Nil, false, err
	}
	if err := checkPayload("payload", payload); err != nil {
		return uuid.Nil, false, err
	}
	var recordedIn uuid.UUID
	runID, err = e.control(ctx, "signal_run", ref, func(tx *store.RunTx) error {
		recordedIn, duplicate, err = tx.SignalKnown(ctx, signalID)
		if err != nil || duplicate {
			return err
		}
		if tx.Run.Status != store.StatusRunning {
			return ErrRunClosed
		}
		id := appendEvent(tx, &SignalReceived{SignalName: name, SignalID: signalID, Payload: payload}, nil)
		tx.InsertSignal(signalID, id)
		tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
		return nil
	})
	if err == nil && duplicate {
		return recordedIn, true, nil
	}
	return runID, false, err
}

// CancelRun asks a run to stop. The run closes once its code has reacted, see docs/adr/0004.
func (e *Engine) CancelRun(ctx context.Context, ref RunRef, reason string) (uuid.UUID, error) {
	if len(reason) > maxReasonBytes {
		return uuid.Nil, invalid("reason has %d bytes, the limit is %d", len(reason), maxReasonBytes)
	}
	return e.control(ctx, "cancel_run", ref, func(tx *store.RunTx) error {
		if tx.Run.CancelRequested {
			return nil // a repeated call, or a second request: one is enough
		}
		if tx.Run.Status != store.StatusRunning {
			return ErrRunClosed
		}
		tx.Run.CancelRequested, tx.Run.CancelReason = true, reason
		appendEvent(tx, &RunCancelRequested{Reason: reason}, nil)
		tasks, err := tx.LockCancellableTasks(ctx)
		if err != nil {
			return err
		}
		for i := range tasks {
			task := &tasks[i]
			if task.LeaseToken != nil {
				// It is running. Whatever it did must not be forgotten, so the run waits for its end.
				tx.RequestTaskCancel(task.ID)
				continue
			}
			var last *Failure
			if len(task.LastFailure) > 0 {
				last = new(Failure)
				if err := json.Unmarshal(task.LastFailure, last); err != nil {
					return err
				}
			}
			e.cancelActivity(tx, task, last, nil)
		}
		tx.EnsureWorkflowTask(e.cfg.WorkflowTaskLease)
		return nil
	})
}

// control runs fn on the run that ref names. If the run closes before it can be locked, and another run with the same
// workflow id has started, fn runs on that one.
func (e *Engine) control(ctx context.Context, op string, ref RunRef, fn func(tx *store.RunTx) error) (uuid.UUID, error) {
	var previous uuid.UUID
	for {
		run, err := e.GetRun(ctx, ref)
		if err != nil {
			return uuid.Nil, err
		}
		if run.ID == previous {
			return run.ID, ErrRunClosed
		}
		err = e.update(ctx, op, run.ID, fn)
		if ref.WorkflowID == "" || !errors.Is(err, ErrRunClosed) {
			return run.ID, err
		}
		previous = run.ID
	}
}
