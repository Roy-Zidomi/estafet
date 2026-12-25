package api

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/store"
	"github.com/Roy-Zidomi/estafet/server/telemetry"
)

type clientService struct {
	pb.UnimplementedClientServiceServer
	engine *engine.Engine
	wait   waiting
}

func (s *clientService) StartRun(ctx context.Context, req *pb.StartRunRequest) (*pb.StartRunResponse, error) {
	runID, created, err := s.engine.StartRun(ctx, engine.StartRequest{
		WorkflowID:   req.WorkflowId,
		WorkflowType: req.WorkflowType,
		TaskQueue:    req.TaskQueue,
		Input:        req.Input,
		RequestID:    req.RequestId,
		TraceContext: telemetry.TraceParent(ctx),
	})
	if err != nil {
		return nil, err
	}
	return &pb.StartRunResponse{RunId: runID.String(), Created: created}, nil
}

func (s *clientService) DescribeRun(ctx context.Context, req *pb.DescribeRunRequest) (*pb.DescribeRunResponse, error) {
	run, err := s.run(ctx, req.Run)
	if err != nil {
		return nil, err
	}
	failure, err := decodeFailure(run.Failure)
	if err != nil {
		return nil, err
	}
	resp := &pb.DescribeRunResponse{Run: runToProto(&run), Input: run.Input, Result: run.Result, Failure: failure}
	if run.Status != store.StatusRunning {
		return resp, nil
	}
	timers, err := s.engine.PendingTimers(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	for _, t := range timers {
		resp.PendingTimers = append(resp.PendingTimers, &pb.PendingTimer{TimerId: t.TimerID, FireAt: timestamppb.New(t.FireAt)})
	}
	tasks, err := s.engine.OpenTasks(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	for i := range tasks {
		if tasks[i].Kind == store.KindWorkflow {
			resp.PendingWorkflowTask, err = pendingWorkflowTask(&tasks[i])
		} else {
			var pending *pb.PendingActivity
			pending, err = pendingActivity(&tasks[i])
			resp.PendingActivities = append(resp.PendingActivities, pending)
		}
		if err != nil {
			return nil, err
		}
	}
	return resp, nil
}

func (s *clientService) ListRuns(ctx context.Context, req *pb.ListRunsRequest) (*pb.ListRunsResponse, error) {
	status, err := statusFromProto(req.Status)
	if err != nil {
		return nil, err
	}
	filter := store.RunFilter{Status: status, WorkflowType: req.WorkflowType, WorkflowID: req.WorkflowId}
	if req.CreatedAfter != nil {
		filter.CreatedAfter = req.CreatedAfter.AsTime()
	}
	if req.CreatedBefore != nil {
		filter.CreatedBefore = req.CreatedBefore.AsTime()
	}
	cursor, err := decodePageToken(req.PageToken)
	if err != nil {
		return nil, err
	}
	size := int(req.PageSize)
	if size <= 0 {
		size = 50
	}
	size = min(size, 200)
	// One more than asked for tells whether there is another page.
	runs, err := s.engine.ListRuns(ctx, filter, cursor, size+1)
	if err != nil {
		return nil, err
	}
	resp := &pb.ListRunsResponse{}
	if len(runs) > size {
		runs = runs[:size]
		resp.NextPageToken = encodePageToken(runs[size-1])
	}
	for i := range runs {
		resp.Runs = append(resp.Runs, runToProto(&runs[i]))
	}
	return resp, nil
}

func (s *clientService) GetHistory(ctx context.Context, req *pb.GetHistoryRequest) (*pb.GetHistoryResponse, error) {
	ref, err := refFromProto(req.Run)
	if err != nil {
		return nil, err
	}
	events, more, err := s.engine.History(ctx, ref, req.AfterEventId, int(req.PageSize))
	if err != nil {
		return nil, err
	}
	out, err := eventsToProto(events)
	if err != nil {
		return nil, err
	}
	return &pb.GetHistoryResponse{Events: out, HasMore: more}, nil
}

func (s *clientService) SignalRun(ctx context.Context, req *pb.SignalRunRequest) (*pb.SignalRunResponse, error) {
	ref, err := refFromProto(req.Run)
	if err != nil {
		return nil, err
	}
	runID, duplicate, err := s.engine.SignalRun(ctx, ref, req.SignalName, req.SignalId, req.Payload)
	if err != nil {
		return nil, err
	}
	return &pb.SignalRunResponse{RunId: runID.String(), Duplicate: duplicate}, nil
}

func (s *clientService) CancelRun(ctx context.Context, req *pb.CancelRunRequest) (*pb.CancelRunResponse, error) {
	ref, err := refFromProto(req.Run)
	if err != nil {
		return nil, err
	}
	runID, err := s.engine.CancelRun(ctx, ref, req.Reason)
	if err != nil {
		return nil, err
	}
	return &pb.CancelRunResponse{RunId: runID.String()}, nil
}

func (s *clientService) WaitRun(ctx context.Context, req *pb.WaitRunRequest) (*pb.WaitRunResponse, error) {
	run, err := s.run(ctx, req.Run)
	if err != nil {
		return nil, err
	}
	const longest = 30 * time.Second
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 || timeout > longest {
		timeout = longest
	}
	// Follow the run that was found first, even if its workflow id is used again in the meantime.
	ref := engine.RunRef{RunID: run.ID}
	err = s.wait.until(ctx, store.RunClosedKey(run.ID), timeout, func() (bool, error) {
		run, err = s.engine.GetRun(ctx, ref)
		return err == nil && run.Status != store.StatusRunning, err
	})
	if err != nil {
		return nil, err
	}
	failure, err := decodeFailure(run.Failure)
	if err != nil {
		return nil, err
	}
	return &pb.WaitRunResponse{
		RunId: run.ID.String(), Status: statusToProto(run.Status), Result: run.Result, Failure: failure,
	}, nil
}

func (s *clientService) run(ctx context.Context, ref *pb.RunRef) (store.Run, error) {
	r, err := refFromProto(ref)
	if err != nil {
		return store.Run{}, err
	}
	return s.engine.GetRun(ctx, r)
}

func refFromProto(ref *pb.RunRef) (engine.RunRef, error) {
	if (ref.GetRunId() == "") == (ref.GetWorkflowId() == "") {
		return engine.RunRef{}, &engine.InvalidError{Message: "set exactly one of run_id and workflow_id"}
	}
	if ref.WorkflowId != "" {
		return engine.RunRef{WorkflowID: ref.WorkflowId}, nil
	}
	id, err := uuid.Parse(ref.RunId)
	if err != nil {
		return engine.RunRef{}, &engine.InvalidError{Message: "run_id is not a UUID"}
	}
	return engine.RunRef{RunID: id}, nil
}

// A page token is the position of the last run: 8 bytes of microseconds and 16 bytes of id.
func encodePageToken(r store.Run) string {
	raw := binary.BigEndian.AppendUint64(nil, uint64(r.CreatedAt.UnixMicro()))
	return base64.RawURLEncoding.EncodeToString(append(raw, r.ID[:]...))
}

func decodePageToken(token string) (*store.RunCursor, error) {
	if token == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(raw) != 24 {
		return nil, &engine.InvalidError{Message: "page_token is not valid"}
	}
	return &store.RunCursor{
		CreatedAt: time.UnixMicro(int64(binary.BigEndian.Uint64(raw))),
		ID:        uuid.UUID(raw[8:]),
	}, nil
}
