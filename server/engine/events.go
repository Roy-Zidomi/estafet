package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// Event types, as stored in history_events.type.
const (
	TypeRunStarted            = "RunStarted"
	TypeWorkflowTaskCompleted = "WorkflowTaskCompleted"
	TypeActivityScheduled     = "ActivityScheduled"
	TypeActivityCompleted     = "ActivityCompleted"
	TypeActivityFailed        = "ActivityFailed"
	TypeActivityCancelled     = "ActivityCancelled"
	TypeTimerStarted          = "TimerStarted"
	TypeTimerFired            = "TimerFired"
	TypeTimerCancelled        = "TimerCancelled"
	TypeSignalReceived        = "SignalReceived"
	TypeRunCancelRequested    = "RunCancelRequested"
	TypeRunCompleted          = "RunCompleted"
	TypeRunFailed             = "RunFailed"
	TypeRunCancelled          = "RunCancelled"
)

// EventPayload is the type-specific part of an event. It is stored as JSON in history_events.payload.
type EventPayload interface{ eventType() string }

// RunStarted is always event 1.
type RunStarted struct {
	WorkflowID   string          `json:"workflowId"`
	WorkflowType string          `json:"workflowType"`
	TaskQueue    string          `json:"taskQueue"`
	Input        json.RawMessage `json:"input,omitempty"`
}

// WorkflowTaskCompleted marks the end of one round of decisions, see docs/adr/0001.
type WorkflowTaskCompleted struct {
	LastSeenEventID int64     `json:"lastSeenEventId"`
	StartedAt       time.Time `json:"startedAt"`
	WorkerID        string    `json:"workerId"`
	Attempt         int32     `json:"attempt"`
}

// ActivityScheduled records that the workflow asked for an activity.
type ActivityScheduled struct {
	ActivityID   int64           `json:"activityId"`
	ActivityType string          `json:"activityType"`
	TaskQueue    string          `json:"taskQueue"`
	Input        json.RawMessage `json:"input,omitempty"`
	Options      ActivityOptions `json:"options"`
	Shielded     bool            `json:"shielded,omitempty"`
}

// ActivityCompleted records the result of the attempt that succeeded.
type ActivityCompleted struct {
	ActivityID       int64           `json:"activityId"`
	ScheduledEventID int64           `json:"scheduledEventId"`
	Result           json.RawMessage `json:"result,omitempty"`
	Attempt          int32           `json:"attempt"`
	WorkerID         string          `json:"workerId"`
}

// ActivityFailed records that the activity failed for good.
type ActivityFailed struct {
	ActivityID       int64   `json:"activityId"`
	ScheduledEventID int64   `json:"scheduledEventId"`
	Failure          Failure `json:"failure"`
	Attempt          int32   `json:"attempt"`
	WorkerID         string  `json:"workerId,omitempty"`
}

// ActivityCancelled records that the run was cancelled before the activity produced a result.
type ActivityCancelled struct {
	ActivityID       int64    `json:"activityId"`
	ScheduledEventID int64    `json:"scheduledEventId"`
	LastFailure      *Failure `json:"lastFailure,omitempty"`
}

// TimerStarted records that the workflow waits for a point in time.
type TimerStarted struct {
	TimerID    int64     `json:"timerId"`
	DurationMS int64     `json:"durationMs"`
	FireAt     time.Time `json:"fireAt"`
}

// TimerFired records that the time has come.
type TimerFired struct {
	TimerID        int64 `json:"timerId"`
	StartedEventID int64 `json:"startedEventId"`
}

// TimerCancelled records that the workflow does not need the timer any more. It is recorded even if the timer has fired
// in the meantime, because it is a decision of the code and replay will make it again.
type TimerCancelled struct {
	TimerID int64 `json:"timerId"`
}

// SignalReceived records a message from outside.
type SignalReceived struct {
	SignalName string          `json:"signalName"`
	SignalID   string          `json:"signalId"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

// RunCancelRequested records that somebody asked the run to stop.
type RunCancelRequested struct {
	Reason string `json:"reason,omitempty"`
}

// RunCancelled closes a run that has stopped after it was asked to.
type RunCancelled struct {
	Reason string `json:"reason,omitempty"`
}

// RunCompleted closes the run with a result.
type RunCompleted struct {
	Result json.RawMessage `json:"result,omitempty"`
}

// RunFailed closes the run with an error.
type RunFailed struct {
	Failure Failure `json:"failure"`
}

func (*RunStarted) eventType() string            { return TypeRunStarted }
func (*WorkflowTaskCompleted) eventType() string { return TypeWorkflowTaskCompleted }
func (*ActivityScheduled) eventType() string     { return TypeActivityScheduled }
func (*ActivityCompleted) eventType() string     { return TypeActivityCompleted }
func (*ActivityFailed) eventType() string        { return TypeActivityFailed }
func (*ActivityCancelled) eventType() string     { return TypeActivityCancelled }
func (*TimerStarted) eventType() string          { return TypeTimerStarted }
func (*TimerFired) eventType() string            { return TypeTimerFired }
func (*TimerCancelled) eventType() string        { return TypeTimerCancelled }
func (*SignalReceived) eventType() string        { return TypeSignalReceived }
func (*RunCancelRequested) eventType() string    { return TypeRunCancelRequested }
func (*RunCancelled) eventType() string          { return TypeRunCancelled }
func (*RunCompleted) eventType() string          { return TypeRunCompleted }
func (*RunFailed) eventType() string             { return TypeRunFailed }

var payloadTypes = map[string]func() EventPayload{
	TypeRunStarted:            func() EventPayload { return new(RunStarted) },
	TypeWorkflowTaskCompleted: func() EventPayload { return new(WorkflowTaskCompleted) },
	TypeActivityScheduled:     func() EventPayload { return new(ActivityScheduled) },
	TypeActivityCompleted:     func() EventPayload { return new(ActivityCompleted) },
	TypeActivityFailed:        func() EventPayload { return new(ActivityFailed) },
	TypeActivityCancelled:     func() EventPayload { return new(ActivityCancelled) },
	TypeTimerStarted:          func() EventPayload { return new(TimerStarted) },
	TypeTimerFired:            func() EventPayload { return new(TimerFired) },
	TypeTimerCancelled:        func() EventPayload { return new(TimerCancelled) },
	TypeSignalReceived:        func() EventPayload { return new(SignalReceived) },
	TypeRunCancelRequested:    func() EventPayload { return new(RunCancelRequested) },
	TypeRunCancelled:          func() EventPayload { return new(RunCancelled) },
	TypeRunCompleted:          func() EventPayload { return new(RunCompleted) },
	TypeRunFailed:             func() EventPayload { return new(RunFailed) },
}

// DecodePayload turns a stored payload back into its Go type.
func DecodePayload(eventType string, payload []byte) (EventPayload, error) {
	create, ok := payloadTypes[eventType]
	if !ok {
		return nil, fmt.Errorf("unknown event type %q", eventType)
	}
	p := create()
	if err := json.Unmarshal(payload, p); err != nil {
		return nil, fmt.Errorf("decode %s: %w", eventType, err)
	}
	return p, nil
}

// toJSON encodes a value without escaping <, > and &, so that user data is stored the way it was sent.
func toJSON(v any) json.RawMessage {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		// All types are ours and all embedded JSON was validated on arrival.
		panic(fmt.Sprintf("encode %T: %v", v, err))
	}
	return bytes.TrimRight(buf.Bytes(), "\n")
}
