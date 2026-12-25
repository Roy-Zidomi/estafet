package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// Errors that callers are expected to handle.
var (
	ErrNotFound  = store.ErrNotFound
	ErrRunClosed = errors.New("the run has already ended")
	ErrLeaseLost = errors.New("the lease is not valid any more: it has expired, or the task was given to another worker or closed")
)

// InvalidError means that the request can never succeed as it is.
type InvalidError struct{ Message string }

func (e *InvalidError) Error() string { return e.Message }

func invalid(format string, args ...any) error {
	return &InvalidError{Message: fmt.Sprintf(format, args...)}
}

// TimeoutKind tells which limit an activity has exceeded.
type TimeoutKind string

// Limits of an activity.
const (
	TimeoutStartToClose    TimeoutKind = "startToClose"
	TimeoutScheduleToStart TimeoutKind = "scheduleToStart"
	TimeoutHeartbeat       TimeoutKind = "heartbeat"
)

// Failure types that the server itself produces.
const (
	FailureTimeout      = "Timeout"
	FailureHistoryLimit = "HistoryLimitExceeded"
)

// Failure describes why an attempt, a workflow task or a run failed.
type Failure struct {
	Type         string          `json:"type"`
	Message      string          `json:"message"`
	Stack        string          `json:"stack,omitempty"`
	NonRetryable bool            `json:"nonRetryable,omitempty"`
	Details      json.RawMessage `json:"details,omitempty"`
	Timeout      TimeoutKind     `json:"timeout,omitempty"`
}

// ActivityOptions are the limits and the retry policy of an activity.
type ActivityOptions struct {
	StartToCloseMS    int64       `json:"startToCloseMs"`
	ScheduleToStartMS int64       `json:"scheduleToStartMs,omitempty"`
	HeartbeatMS       int64       `json:"heartbeatMs,omitempty"`
	Retry             RetryPolicy `json:"retry"`
}

// RetryPolicy decides whether and when a failed attempt is repeated.
type RetryPolicy struct {
	InitialIntervalMS  int64    `json:"initialIntervalMs"`
	BackoffCoefficient float64  `json:"backoffCoefficient"`
	MaxIntervalMS      int64    `json:"maxIntervalMs"`
	MaxAttempts        int32    `json:"maxAttempts"` // 0 = no limit
	NonRetryableTypes  []string `json:"nonRetryableTypes,omitempty"`
}

// Defaults for fields that the worker left empty.
const (
	defaultInitialIntervalMS = 1_000
	defaultBackoff           = 2.0
	defaultMaxIntervalMS     = 60_000
	maxDurationMS            = 10 * 365 * 24 * 60 * 60 * 1000 // ten years
)

func (o ActivityOptions) normalize() (ActivityOptions, error) {
	r := &o.Retry
	if r.InitialIntervalMS == 0 {
		r.InitialIntervalMS = defaultInitialIntervalMS
	}
	if r.BackoffCoefficient == 0 {
		r.BackoffCoefficient = defaultBackoff
	}
	if r.MaxIntervalMS == 0 {
		r.MaxIntervalMS = max(defaultMaxIntervalMS, r.InitialIntervalMS)
	}
	switch {
	case o.StartToCloseMS <= 0:
		return o, invalid("start_to_close_timeout_ms must be positive")
	case o.ScheduleToStartMS < 0 || o.HeartbeatMS < 0 || r.InitialIntervalMS < 0 || r.MaxAttempts < 0:
		return o, invalid("activity options must not be negative")
	case r.BackoffCoefficient < 1 || math.IsNaN(r.BackoffCoefficient) || math.IsInf(r.BackoffCoefficient, 0):
		return o, invalid("backoff_coefficient must be at least 1")
	case r.MaxIntervalMS < r.InitialIntervalMS:
		return o, invalid("max_interval_ms must not be smaller than initial_interval_ms")
	case max(o.StartToCloseMS, o.ScheduleToStartMS, o.HeartbeatMS, r.MaxIntervalMS) > maxDurationMS:
		return o, invalid("activity options must not exceed ten years")
	}
	return o, nil
}

// leaseMS is how long a worker may be silent: until the attempt times out or the next heartbeat is due.
func (o ActivityOptions) leaseMS() int64 {
	if o.HeartbeatMS > 0 {
		return min(o.HeartbeatMS, o.StartToCloseMS)
	}
	return o.StartToCloseMS
}

// Next returns the delay before the next attempt, or false if the activity has failed for good.
// attempt is the number of the attempt that just failed, starting at 1. random is a number in [0, 1).
func (p RetryPolicy) Next(attempt int32, f Failure, random float64) (time.Duration, bool) {
	if f.NonRetryable || slices.Contains(p.NonRetryableTypes, f.Type) {
		return 0, false
	}
	if p.MaxAttempts > 0 && attempt >= p.MaxAttempts {
		return 0, false
	}
	// The power can overflow to +Inf. The minimum handles that.
	ms := math.Min(float64(p.MaxIntervalMS), float64(p.InitialIntervalMS)*math.Pow(p.BackoffCoefficient, float64(attempt-1)))
	// Jitter: without it, all activities that failed because of the same outage would come back at the same moment.
	ms *= 0.5 + random/2
	return time.Duration(ms * float64(time.Millisecond)), true
}
