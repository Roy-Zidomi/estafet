package api

import (
	"encoding/json"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func timeToProto(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func statusToProto(s store.RunStatus) pb.RunStatus {
	switch s {
	case store.StatusRunning:
		return pb.RunStatus_RUN_STATUS_RUNNING
	case store.StatusCompleted:
		return pb.RunStatus_RUN_STATUS_COMPLETED
	case store.StatusFailed:
		return pb.RunStatus_RUN_STATUS_FAILED
	case store.StatusCancelled:
		return pb.RunStatus_RUN_STATUS_CANCELLED
	}
	return pb.RunStatus_RUN_STATUS_UNSPECIFIED
}

func statusFromProto(s pb.RunStatus) (store.RunStatus, error) {
	switch s {
	case pb.RunStatus_RUN_STATUS_UNSPECIFIED:
		return "", nil
	case pb.RunStatus_RUN_STATUS_RUNNING:
		return store.StatusRunning, nil
	case pb.RunStatus_RUN_STATUS_COMPLETED:
		return store.StatusCompleted, nil
	case pb.RunStatus_RUN_STATUS_FAILED:
		return store.StatusFailed, nil
	case pb.RunStatus_RUN_STATUS_CANCELLED:
		return store.StatusCancelled, nil
	}
	return "", &engine.InvalidError{Message: "unknown run status"}
}

func runToProto(r *store.Run) *pb.RunInfo {
	return &pb.RunInfo{
		RunId:           r.ID.String(),
		WorkflowId:      r.WorkflowID,
		WorkflowType:    r.WorkflowType,
		TaskQueue:       r.TaskQueue,
		Status:          statusToProto(r.Status),
		CancelRequested: r.CancelRequested,
		HistoryLength:   r.NextEventID - 1,
		CreatedAt:       timestamppb.New(r.CreatedAt),
		ClosedAt:        timeToProto(r.ClosedAt),
	}
}

var timeoutKinds = map[engine.TimeoutKind]pb.TimeoutKind{
	"":                            pb.TimeoutKind_TIMEOUT_KIND_UNSPECIFIED,
	engine.TimeoutStartToClose:    pb.TimeoutKind_TIMEOUT_KIND_START_TO_CLOSE,
	engine.TimeoutScheduleToStart: pb.TimeoutKind_TIMEOUT_KIND_SCHEDULE_TO_START,
	engine.TimeoutHeartbeat:       pb.TimeoutKind_TIMEOUT_KIND_HEARTBEAT,
}

func failureToProto(f *engine.Failure) *pb.Failure {
	if f == nil {
		return nil
	}
	return &pb.Failure{
		Type: f.Type, Message: f.Message, Stack: f.Stack, NonRetryable: f.NonRetryable, Details: f.Details,
		Timeout: timeoutKinds[f.Timeout],
	}
}

func failureFromProto(f *pb.Failure) engine.Failure {
	out := engine.Failure{
		Type: f.GetType(), Message: f.GetMessage(), Stack: f.GetStack(), NonRetryable: f.GetNonRetryable(), Details: f.GetDetails(),
	}
	if out.Type == "" {
		out.Type = "Error"
	}
	for kind, value := range timeoutKinds {
		if value == f.GetTimeout() {
			out.Timeout = kind
		}
	}
	return out
}

func decodeFailure(raw json.RawMessage) (*pb.Failure, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var f engine.Failure
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("stored failure: %w", err)
	}
	return failureToProto(&f), nil
}

func optionsToProto(o engine.ActivityOptions) *pb.ActivityOptions {
	return &pb.ActivityOptions{
		StartToCloseTimeoutMs:    o.StartToCloseMS,
		ScheduleToStartTimeoutMs: o.ScheduleToStartMS,
		HeartbeatTimeoutMs:       o.HeartbeatMS,
		Retry: &pb.RetryPolicy{
			InitialIntervalMs:  o.Retry.InitialIntervalMS,
			BackoffCoefficient: o.Retry.BackoffCoefficient,
			MaxIntervalMs:      o.Retry.MaxIntervalMS,
			MaxAttempts:        o.Retry.MaxAttempts,
			NonRetryableTypes:  o.Retry.NonRetryableTypes,
		},
	}
}

func optionsFromProto(o *pb.ActivityOptions) engine.ActivityOptions {
	return engine.ActivityOptions{
		StartToCloseMS:    o.GetStartToCloseTimeoutMs(),
		ScheduleToStartMS: o.GetScheduleToStartTimeoutMs(),
		HeartbeatMS:       o.GetHeartbeatTimeoutMs(),
		Retry: engine.RetryPolicy{
			InitialIntervalMS:  o.GetRetry().GetInitialIntervalMs(),
			BackoffCoefficient: o.GetRetry().GetBackoffCoefficient(),
			MaxIntervalMS:      o.GetRetry().GetMaxIntervalMs(),
			MaxAttempts:        o.GetRetry().GetMaxAttempts(),
			NonRetryableTypes:  o.GetRetry().GetNonRetryableTypes(),
		},
	}
}

func commandsFromProto(cmds []*pb.Command) ([]engine.Command, error) {
	out := make([]engine.Command, 0, len(cmds))
	for i, c := range cmds {
		switch c := c.Command.(type) {
		case *pb.Command_ScheduleActivity:
			a := c.ScheduleActivity
			out = append(out, engine.ScheduleActivity{
				ActivityID: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input,
				Options: optionsFromProto(a.Options), Shielded: a.Shielded,
			})
		case *pb.Command_StartTimer:
			out = append(out, engine.StartTimer{TimerID: c.StartTimer.TimerId, DurationMS: c.StartTimer.DurationMs})
		case *pb.Command_CancelTimer:
			out = append(out, engine.CancelTimer{TimerID: c.CancelTimer.TimerId})
		case *pb.Command_ConfirmCancel:
			out = append(out, engine.ConfirmCancel{})
		case *pb.Command_CompleteRun:
			out = append(out, engine.CompleteRun{Result: c.CompleteRun.Result})
		case *pb.Command_FailRun:
			out = append(out, engine.FailRun{Failure: failureFromProto(c.FailRun.Failure)})
		default:
			return nil, &engine.InvalidError{Message: fmt.Sprintf("command %d has an unknown type", i+1)}
		}
	}
	return out, nil
}

func eventsToProto(events []store.Event) ([]*pb.HistoryEvent, error) {
	out := make([]*pb.HistoryEvent, 0, len(events))
	for _, e := range events {
		p, err := engine.DecodePayload(e.Type, e.Payload)
		if err != nil {
			return nil, fmt.Errorf("run %s, event %d: %w", e.RunID, e.EventID, err)
		}
		event := &pb.HistoryEvent{EventId: e.EventID, EventTime: timestamppb.New(e.CreatedAt)}
		setAttributes(event, p)
		out = append(out, event)
	}
	return out, nil
}

func setAttributes(event *pb.HistoryEvent, payload engine.EventPayload) {
	switch p := payload.(type) {
	case *engine.RunStarted:
		event.Attributes = &pb.HistoryEvent_RunStarted{RunStarted: &pb.RunStarted{
			WorkflowId: p.WorkflowID, WorkflowType: p.WorkflowType, TaskQueue: p.TaskQueue, Input: p.Input,
		}}
	case *engine.WorkflowTaskCompleted:
		event.Attributes = &pb.HistoryEvent_WorkflowTaskCompleted{WorkflowTaskCompleted: &pb.WorkflowTaskCompleted{
			LastSeenEventId: p.LastSeenEventID, StartedAt: timestamppb.New(p.StartedAt), WorkerId: p.WorkerID, Attempt: p.Attempt,
		}}
	case *engine.ActivityScheduled:
		event.Attributes = &pb.HistoryEvent_ActivityScheduled{ActivityScheduled: &pb.ActivityScheduled{
			ActivityId: p.ActivityID, ActivityType: p.ActivityType, TaskQueue: p.TaskQueue, Input: p.Input,
			Options: optionsToProto(p.Options), Shielded: p.Shielded,
		}}
	case *engine.ActivityCompleted:
		event.Attributes = &pb.HistoryEvent_ActivityCompleted{ActivityCompleted: &pb.ActivityCompleted{
			ActivityId: p.ActivityID, ScheduledEventId: p.ScheduledEventID, Result: p.Result, Attempt: p.Attempt, WorkerId: p.WorkerID,
		}}
	case *engine.ActivityFailed:
		event.Attributes = &pb.HistoryEvent_ActivityFailed{ActivityFailed: &pb.ActivityFailed{
			ActivityId: p.ActivityID, ScheduledEventId: p.ScheduledEventID, Failure: failureToProto(&p.Failure),
			Attempt: p.Attempt, WorkerId: p.WorkerID,
		}}
	case *engine.ActivityCancelled:
		event.Attributes = &pb.HistoryEvent_ActivityCancelled{ActivityCancelled: &pb.ActivityCancelled{
			ActivityId: p.ActivityID, ScheduledEventId: p.ScheduledEventID, LastFailure: failureToProto(p.LastFailure),
		}}
	case *engine.TimerStarted:
		event.Attributes = &pb.HistoryEvent_TimerStarted{TimerStarted: &pb.TimerStarted{
			TimerId: p.TimerID, DurationMs: p.DurationMS, FireAt: timestamppb.New(p.FireAt),
		}}
	case *engine.TimerFired:
		event.Attributes = &pb.HistoryEvent_TimerFired{TimerFired: &pb.TimerFired{
			TimerId: p.TimerID, StartedEventId: p.StartedEventID,
		}}
	case *engine.TimerCancelled:
		event.Attributes = &pb.HistoryEvent_TimerCancelled{TimerCancelled: &pb.TimerCancelled{TimerId: p.TimerID}}
	case *engine.SignalReceived:
		event.Attributes = &pb.HistoryEvent_SignalReceived{SignalReceived: &pb.SignalReceived{
			SignalName: p.SignalName, SignalId: p.SignalID, Payload: p.Payload,
		}}
	case *engine.RunCancelRequested:
		event.Attributes = &pb.HistoryEvent_RunCancelRequested{RunCancelRequested: &pb.RunCancelRequested{Reason: p.Reason}}
	case *engine.RunCancelled:
		event.Attributes = &pb.HistoryEvent_RunCancelled{RunCancelled: &pb.RunCancelled{Reason: p.Reason}}
	case *engine.RunCompleted:
		event.Attributes = &pb.HistoryEvent_RunCompleted{RunCompleted: &pb.RunCompleted{Result: p.Result}}
	case *engine.RunFailed:
		event.Attributes = &pb.HistoryEvent_RunFailed{RunFailed: &pb.RunFailed{Failure: failureToProto(&p.Failure)}}
	default:
		panic(fmt.Sprintf("no wire format for %T", payload))
	}
}

func pendingState(t *store.Task) pb.PendingState {
	if t.LeaseToken != nil {
		return pb.PendingState_PENDING_STATE_LEASED
	}
	return pb.PendingState_PENDING_STATE_QUEUED
}

func pendingActivity(t *store.Task) (*pb.PendingActivity, error) {
	options, err := engine.TaskOptions(t)
	if err != nil {
		return nil, err
	}
	failure, err := decodeFailure(t.LastFailure)
	if err != nil {
		return nil, err
	}
	p := &pb.PendingActivity{
		ActivityId: *t.ActivityID, ActivityType: *t.ActivityType, State: pendingState(t), Attempt: t.Attempt,
		MaxAttempts: options.Retry.MaxAttempts, LastFailure: failure, ScheduledAt: timestamppb.New(t.CreatedAt),
		LeaseExpiresAt: timeToProto(t.LeaseExpiresAt), HeartbeatDetails: t.HeartbeatDetails,
	}
	if t.WorkerID != nil {
		p.WorkerId = *t.WorkerID
	} else {
		p.AvailableAt = timestamppb.New(t.AvailableAt)
	}
	return p, nil
}

func pendingWorkflowTask(t *store.Task) (*pb.PendingWorkflowTask, error) {
	failure, err := decodeFailure(t.LastFailure)
	if err != nil {
		return nil, err
	}
	p := &pb.PendingWorkflowTask{
		State: pendingState(t), Attempt: t.Attempt, LastFailure: failure, AvailableAt: timestamppb.New(t.AvailableAt),
	}
	if t.WorkerID != nil {
		p.WorkerId = *t.WorkerID
	}
	return p, nil
}
