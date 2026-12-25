// Package engine decides what every operation does to a run. The rules are described in docs/ARCHITECTURE.md.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/metrics"
	"github.com/Roy-Zidomi/estafet/server/store"
)

// Limits that are part of the contract.
const (
	MaxPayloadBytes  = 1 << 20
	MaxHistoryEvents = 10_000
	maxNameBytes     = 255
)

// Config holds the settings of the engine. Zero values select the defaults.
type Config struct {
	// WorkflowTaskLease is how long a worker may take for one round of decisions.
	WorkflowTaskLease time.Duration
	// MaxHistoryEvents can be lowered in tests.
	MaxHistoryEvents int64
	Metrics          *metrics.Metrics
}

// Engine implements the operations on runs. It keeps no state of its own.
type Engine struct {
	store   *store.Store
	cfg     Config
	metrics *metrics.Metrics
	random  func() float64
}

// New creates an engine.
func New(s *store.Store, cfg Config) *Engine {
	if cfg.WorkflowTaskLease <= 0 {
		cfg.WorkflowTaskLease = 10 * time.Second
	}
	if cfg.MaxHistoryEvents <= 0 || cfg.MaxHistoryEvents > MaxHistoryEvents {
		cfg.MaxHistoryEvents = MaxHistoryEvents
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.Discard()
	}
	return &Engine{store: s, cfg: cfg, metrics: cfg.Metrics, random: rand.Float64}
}

// errHistoryFull aborts a transaction that would leave no room for the event that closes the run.
var errHistoryFull = errors.New("history limit reached")

// update runs fn with the run locked. If the history would become too long, nothing that fn did is stored and the
// run is failed instead.
func (e *Engine) update(ctx context.Context, op string, runID uuid.UUID, fn func(tx *store.RunTx) error) error {
	err := e.store.InRunTx(ctx, op, runID, func(tx *store.RunTx) error {
		if err := fn(tx); err != nil {
			return err
		}
		// A running run always keeps one number free, so that it can still be closed.
		last := tx.Run.NextEventID - 1
		if last > e.cfg.MaxHistoryEvents || (tx.Run.Status == store.StatusRunning && last == e.cfg.MaxHistoryEvents) {
			return errHistoryFull
		}
		return nil
	})
	if !errors.Is(err, errHistoryFull) {
		return err
	}
	err = e.store.InRunTx(ctx, "fail_full_run", runID, func(tx *store.RunTx) error {
		if tx.Run.Status != store.StatusRunning {
			return nil
		}
		e.closeRun(tx, store.StatusFailed, &RunFailed{Failure: Failure{
			Type:         FailureHistoryLimit,
			Message:      historyLimitMessage(e.cfg.MaxHistoryEvents),
			NonRetryable: true,
		}})
		return nil
	})
	if err != nil {
		return err
	}
	return ErrRunClosed
}

func historyLimitMessage(limit int64) string {
	return "the history of this run has reached the limit of " + itoa(limit) +
		" events; split the work into several runs"
}

// appendEvent records an event. lease is the lease under which a worker reported it, or nil.
func appendEvent(tx *store.RunTx, p EventPayload, lease *uuid.UUID) int64 {
	return tx.Append(p.eventType(), toJSON(p), lease)
}

// closeRun records the last event, drops all open work and cancels all timers.
func (e *Engine) closeRun(tx *store.RunTx, status store.RunStatus, p EventPayload) {
	appendEvent(tx, p, nil)
	tx.Run.Status = status
	now := tx.Now
	tx.Run.ClosedAt = &now
	switch p := p.(type) {
	case *RunCompleted:
		tx.Run.Result = p.Result
	case *RunFailed:
		tx.Run.Failure = toJSON(p.Failure)
	}
	tx.DeleteAllTasks()
	if tx.Run.LastTimerID > 0 {
		tx.CancelAllTimers()
	}
	tx.Wake(store.RunClosedKey(tx.Run.ID))
	duration := now.Sub(tx.Run.CreatedAt).Seconds()
	tx.AfterCommit(func() {
		e.metrics.RunDuration.WithLabelValues(tx.Run.WorkflowType, string(status)).Observe(duration)
	})
}

func checkPayload(name string, data json.RawMessage) error {
	if len(data) == 0 {
		return nil
	}
	if len(data) > MaxPayloadBytes {
		return invalid("%s has %d bytes, the limit is %d bytes (1 MB)", name, len(data), MaxPayloadBytes)
	}
	if !utf8.Valid(data) || !json.Valid(data) {
		return invalid("%s is not valid JSON", name)
	}
	return nil
}

func checkName(field, value string) error {
	if value == "" {
		return invalid("%s must not be empty", field)
	}
	return checkOptionalName(field, value)
}

func checkOptionalName(field, value string) error {
	if len(value) > maxNameBytes {
		return invalid("%s has %d bytes, the limit is %d", field, len(value), maxNameBytes)
	}
	for _, r := range value {
		if r < ' ' || r == utf8.RuneError {
			return invalid("%s contains characters that are not allowed", field)
		}
	}
	return nil
}
