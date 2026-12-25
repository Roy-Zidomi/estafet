package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/store"
)

type workerService struct {
	pb.UnimplementedWorkerServiceServer
	engine *engine.Engine
	wait   waiting
	log    *slog.Logger
}

// leaseTimeout limits one attempt to take a task. It replaces the deadline of the caller, see poll.
const leaseTimeout = 5 * time.Second

// poll waits until lease returns a task. taskOf gives access to the row, so that it can be returned.
func poll[T any](ctx context.Context, s *workerService, kind store.TaskKind, queue, workerID string,
	lease func(ctx context.Context, queue, workerID string) (*T, error), taskOf func(*T) *store.Task,
) (*T, error) {
	if queue == "" || workerID == "" {
		return nil, &engine.InvalidError{Message: "task_queue and worker_id must not be empty"}
	}
	key := store.WakeKey(kind, queue)
	var result *T
	err := s.wait.until(ctx, key, s.wait.timeout, func() (bool, error) {
		// Not interrupted by the caller: a statement that is cut off could have leased a task that nobody knows about.
		leaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseTimeout)
		defer cancel()
		task, err := lease(leaseCtx, queue, workerID)
		if err != nil || task == nil {
			return false, err
		}
		if ctx.Err() != nil {
			if err := s.engine.ReturnUndelivered(leaseCtx, taskOf(task)); err != nil {
				s.log.WarnContext(ctx, "could not return a task, it will come back when the lease expires", "error", err)
			}
			return false, ctx.Err()
		}
		result = task
		return true, nil
	})
	if result != nil {
		// Where there was one task there may be more. If not, the next poll finds nothing and the chain ends.
		s.wait.hub.WakeOne(key)
	}
	return result, err
}

func (s *workerService) PollWorkflowTask(ctx context.Context, req *pb.PollWorkflowTaskRequest) (*pb.PollWorkflowTaskResponse, error) {
	t, err := poll(ctx, s, store.KindWorkflow, req.TaskQueue, req.WorkerId, s.engine.LeaseWorkflowTask,
		func(t *engine.WorkflowTask) *store.Task { return &t.Task })
	if err != nil || t == nil {
		return &pb.PollWorkflowTaskResponse{}, err
	}
	history, err := eventsToProto(t.History)
	if err != nil {
		return nil, err
	}
	return &pb.PollWorkflowTaskResponse{Task: &pb.WorkflowTask{
		Lease:        leaseToProto(&t.Task),
		WorkflowId:   t.Run.WorkflowID,
		WorkflowType: t.Run.WorkflowType,
		Attempt:      t.Task.Attempt,
		StartedAt:    timestamppb.New(*t.Task.StartedAt),
		LastEventId:  t.LastEventID,
		History:      history,
		TraceContext: t.Run.TraceContext,
	}}, nil
}

func (s *workerService) CompleteWorkflowTask(ctx context.Context, req *pb.CompleteWorkflowTaskRequest) (*pb.CompleteWorkflowTaskResponse, error) {
	lease, err := leaseFromProto(req.Lease)
	if err != nil {
		return nil, err
	}
	commands, err := commandsFromProto(req.Commands)
	if err != nil {
		return nil, err
	}
	rejected, err := s.engine.CompleteWorkflowTask(ctx, lease, req.LastSeenEventId, commands)
	if err != nil {
		return nil, err
	}
	return &pb.CompleteWorkflowTaskResponse{RejectedUnseenEvents: rejected}, nil
}

func (s *workerService) FailWorkflowTask(ctx context.Context, req *pb.FailWorkflowTaskRequest) (*pb.FailWorkflowTaskResponse, error) {
	lease, err := leaseFromProto(req.Lease)
	if err != nil {
		return nil, err
	}
	if err := s.engine.FailWorkflowTask(ctx, lease, failureFromProto(req.Failure), req.Released); err != nil {
		return nil, err
	}
	return &pb.FailWorkflowTaskResponse{}, nil
}

func (s *workerService) PollActivityTask(ctx context.Context, req *pb.PollActivityTaskRequest) (*pb.PollActivityTaskResponse, error) {
	t, err := poll(ctx, s, store.KindActivity, req.TaskQueue, req.WorkerId, s.engine.LeaseActivityTask,
		func(t *engine.ActivityTask) *store.Task { return &t.Task })
	if err != nil || t == nil {
		return &pb.PollActivityTaskResponse{}, err
	}
	options, err := engine.TaskOptions(&t.Task)
	if err != nil {
		return nil, err
	}
	return &pb.PollActivityTaskResponse{Task: &pb.ActivityTask{
		Lease:            leaseToProto(&t.Task),
		WorkflowId:       t.Run.WorkflowID,
		WorkflowType:     t.Run.WorkflowType,
		ActivityId:       *t.Task.ActivityID,
		ActivityType:     *t.Task.ActivityType,
		Input:            t.Task.Input,
		Attempt:          t.Task.Attempt,
		IdempotencyKey:   t.IdempotencyKey(),
		Options:          optionsToProto(options),
		LeaseMs:          t.Task.LeaseMS,
		HeartbeatDetails: t.Task.HeartbeatDetails,
		TraceContext:     t.Run.TraceContext,
	}}, nil
}

func (s *workerService) CompleteActivityTask(ctx context.Context, req *pb.CompleteActivityTaskRequest) (*pb.CompleteActivityTaskResponse, error) {
	lease, err := leaseFromProto(req.Lease)
	if err != nil {
		return nil, err
	}
	if err := s.engine.CompleteActivityTask(ctx, lease, req.Result); err != nil {
		return nil, err
	}
	return &pb.CompleteActivityTaskResponse{}, nil
}

func (s *workerService) FailActivityTask(ctx context.Context, req *pb.FailActivityTaskRequest) (*pb.FailActivityTaskResponse, error) {
	lease, err := leaseFromProto(req.Lease)
	if err != nil {
		return nil, err
	}
	willRetry, err := s.engine.FailActivityTask(ctx, lease, failureFromProto(req.Failure), req.Cancelled)
	if err != nil {
		return nil, err
	}
	return &pb.FailActivityTaskResponse{WillRetry: willRetry}, nil
}

func (s *workerService) HeartbeatActivityTask(ctx context.Context, req *pb.HeartbeatActivityTaskRequest) (*pb.HeartbeatActivityTaskResponse, error) {
	lease, err := leaseFromProto(req.Lease)
	if err != nil {
		return nil, err
	}
	h, err := s.engine.Heartbeat(ctx, lease, req.Details)
	if err != nil {
		return nil, err
	}
	return &pb.HeartbeatActivityTaskResponse{CancelRequested: h.CancelRequested, LeaseMs: h.Lease.Milliseconds()}, nil
}

func leaseToProto(t *store.Task) *pb.TaskLease {
	return &pb.TaskLease{RunId: t.RunID.String(), TaskId: t.ID.String(), LeaseToken: t.LeaseToken.String()}
}

func leaseFromProto(l *pb.TaskLease) (engine.Lease, error) {
	runID, err1 := uuid.Parse(l.GetRunId())
	taskID, err2 := uuid.Parse(l.GetTaskId())
	token, err3 := uuid.Parse(l.GetLeaseToken())
	if errors.Join(err1, err2, err3) != nil {
		return engine.Lease{}, &engine.InvalidError{Message: "lease must contain run_id, task_id and lease_token"}
	}
	return engine.Lease{RunID: runID, TaskID: taskID, Token: token}, nil
}
