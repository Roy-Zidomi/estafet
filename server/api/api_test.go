package api_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Roy-Zidomi/estafet/internal/testdb"
	"github.com/Roy-Zidomi/estafet/server/api"
	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/store"
)

const apiKey = "secret-1"

type fixture struct {
	t       *testing.T
	store   *store.Store
	runs    pb.ClientServiceClient
	tasks   pb.WorkerServiceClient
	health  grpc_health_v1.HealthClient
	shut    func()
	address string
}

// setup starts a server with a database of its own. notifications tells whether waiting calls are woken up.
func setup(t *testing.T, cfg api.Config, notifications bool) *fixture {
	t.Helper()
	t.Parallel()
	return startServer(t, testdb.URL(t), cfg, notifications)
}

// startServer starts a server on a real port.
func startServer(t *testing.T, database string, cfg api.Config, notifications bool) *fixture {
	t.Helper()
	s, err := store.Open(t.Context(), database, 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	hub := api.NewHub()
	cfg.APIKeys = []string{apiKey, "secret-2"}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := api.New(engine.New(s, engine.Config{}), hub, cfg, log)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.GRPC().Serve(listener) }()
	if notifications {
		s.OnWake(hub.Announce)
		ready := make(chan struct{})
		var loops sync.WaitGroup
		loops.Go(func() { _ = s.Listen(t.Context(), func() { close(ready) }, hub.Receive) })
		loops.Go(func() { hub.Broadcast(t.Context(), s.Notify, log) })
		t.Cleanup(loops.Wait)
		<-ready
	}
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{
		t: t, store: s, address: listener.Addr().String(),
		runs: pb.NewClientServiceClient(conn), tasks: pb.NewWorkerServiceClient(conn), health: grpc_health_v1.NewHealthClient(conn),
		shut: func() { server.Shutdown(context.Background()) },
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.GRPC().Stop()
	})
	return f
}

func (f *fixture) ctx() context.Context {
	return metadata.AppendToOutgoingContext(f.t.Context(), "authorization", "Bearer "+apiKey)
}

func (f *fixture) start(workflowID, workflowType string) string {
	f.t.Helper()
	resp, err := f.runs.StartRun(f.ctx(), &pb.StartRunRequest{WorkflowId: workflowID, WorkflowType: workflowType, TaskQueue: "q"})
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.RunId
}

func (f *fixture) complete(result string) {
	f.t.Helper()
	poll, err := f.tasks.PollWorkflowTask(f.ctx(), &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
	if err != nil || poll.Task == nil {
		f.t.Fatalf("poll: %v, %v", poll, err)
	}
	_, err = f.tasks.CompleteWorkflowTask(f.ctx(), &pb.CompleteWorkflowTaskRequest{
		Lease: poll.Task.Lease, LastSeenEventId: poll.Task.LastEventId,
		Commands: []*pb.Command{{Command: &pb.Command_CompleteRun{CompleteRun: &pb.CompleteRun{Result: []byte(result)}}}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func wantCode(t *testing.T, err error, code codes.Code, trailer metadata.MD, reason string) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("got %v, want code %s", err, code)
	}
	if got := trailer.Get("estafet-reason"); reason != "" && (len(got) != 1 || got[0] != reason) {
		t.Fatalf("reason is %v, want %s", got, reason)
	}
}

func TestCallsNeedAnAPIKey(t *testing.T) {
	f := setup(t, api.Config{}, false)
	for name, value := range map[string]string{
		"missing": "", "wrong": "Bearer secret-3", "prefix of a key": "Bearer secret-", "without scheme": apiKey,
	} {
		ctx := t.Context()
		if value != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", value)
		}
		_, err := f.runs.ListRuns(ctx, &pb.ListRunsRequest{})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: got %v", name, err)
		}
		_, err = f.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: got %v", name, err)
		}
	}
	// Two keys are valid during a rotation.
	second := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer secret-2")
	if _, err := f.runs.ListRuns(second, &pb.ListRunsRequest{}); err != nil {
		t.Error(err)
	}
	// Health checks work without a key.
	if _, err := f.health.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Error(err)
	}
}

func TestErrorsCarryAReason(t *testing.T) {
	f := setup(t, api.Config{}, false)
	var trailer metadata.MD

	_, err := f.runs.DescribeRun(f.ctx(), &pb.DescribeRunRequest{Run: &pb.RunRef{WorkflowId: "nope"}}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.NotFound, trailer, "RUN_NOT_FOUND")

	_, err = f.runs.StartRun(f.ctx(), &pb.StartRunRequest{WorkflowType: "t", TaskQueue: "q"}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.InvalidArgument, trailer, "INVALID")

	f.start("order-1", "order")
	poll, err := f.tasks.PollWorkflowTask(f.ctx(), &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
	if err != nil {
		t.Fatal(err)
	}
	stale := poll.Task.Lease
	stale.LeaseToken = "00000000-0000-4000-8000-000000000000"
	_, err = f.tasks.CompleteWorkflowTask(f.ctx(), &pb.CompleteWorkflowTaskRequest{Lease: stale, LastSeenEventId: 1}, grpc.Trailer(&trailer))
	wantCode(t, err, codes.Aborted, trailer, "LEASE_LOST")
}

func TestAPollReturnsAsSoonAsThereIsWork(t *testing.T) {
	for _, notifications := range []bool{true, false} {
		t.Run(fmt.Sprintf("notifications=%v", notifications), func(t *testing.T) {
			// Without notifications the poll finds the task at the next interval. It must never miss it.
			f := setup(t, api.Config{PollInterval: 300 * time.Millisecond, PollTimeout: 10 * time.Second}, notifications)
			type answer struct {
				task *pb.WorkflowTask
				err  error
			}
			answers := make(chan answer, 1)
			go func() {
				resp, err := f.tasks.PollWorkflowTask(f.ctx(), &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
				answers <- answer{resp.GetTask(), err}
			}()
			time.Sleep(50 * time.Millisecond) // the poll is waiting now
			started := time.Now()
			id := f.start("order-1", "order")
			got := <-answers
			if got.err != nil || got.task.GetLease().GetRunId() != id {
				t.Fatalf("got %v, %v", got.task, got.err)
			}
			if waited := time.Since(started); waited > 5*time.Second {
				t.Fatalf("the poll took %s", waited)
			}
		})
	}
}

// The interval is so long that only a message from the other server can end the wait in time.
func TestACommitOnOneServerWakesCallsOnAnother(t *testing.T) {
	t.Parallel()
	cfg := api.Config{PollInterval: time.Hour, PollTimeout: time.Hour}
	database := testdb.URL(t)
	a, b := startServer(t, database, cfg, true), startServer(t, database, cfg, true)
	ctx, cancel := context.WithTimeout(b.ctx(), 20*time.Second)
	defer cancel()

	polled := make(chan *pb.WorkflowTask, 1)
	go func() {
		resp, err := b.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
		if err != nil {
			t.Error(err)
		}
		polled <- resp.GetTask()
	}()
	time.Sleep(100 * time.Millisecond) // the poll is waiting now
	id := a.start("order-1", "order")
	task := <-polled
	if task.GetLease().GetRunId() != id {
		t.Fatalf("got %v, want a task of run %s", task, id)
	}

	ended := make(chan *pb.WaitRunResponse, 1)
	go func() {
		resp, err := b.runs.WaitRun(ctx, &pb.WaitRunRequest{Run: &pb.RunRef{RunId: id}})
		if err != nil {
			t.Error(err)
		}
		ended <- resp
	}()
	time.Sleep(100 * time.Millisecond)
	_, err := a.tasks.CompleteWorkflowTask(a.ctx(), &pb.CompleteWorkflowTaskRequest{
		Lease: task.Lease, LastSeenEventId: task.LastEventId,
		Commands: []*pb.Command{{Command: &pb.Command_CompleteRun{CompleteRun: &pb.CompleteRun{Result: []byte("1")}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp := <-ended; resp.GetStatus() != pb.RunStatus_RUN_STATUS_COMPLETED {
		t.Fatalf("got %v", resp)
	}
}

func TestAnEmptyPollReturnsWithoutATask(t *testing.T) {
	f := setup(t, api.Config{PollTimeout: 50 * time.Millisecond}, false)
	resp, err := f.tasks.PollActivityTask(f.ctx(), &pb.PollActivityTaskRequest{TaskQueue: "q", WorkerId: "w"})
	if err != nil || resp.Task != nil {
		t.Fatalf("got %v, %v", resp, err)
	}
}

func TestM03_APollThatWasGivenUpDoesNotKeepATask(t *testing.T) {
	f := setup(t, api.Config{PollInterval: 10 * time.Millisecond}, true)
	f.start("order-1", "order")

	// Hold up the statement that leases the task until the worker has gone away.
	lock, err := f.store.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(t.Context(), "LOCK TABLE tasks IN EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	ctx, leave := context.WithCancel(f.ctx())
	left := make(chan struct{})
	go func() {
		_, _ = f.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "gone"})
		close(left)
	}()
	for waiting := 0; waiting == 0; {
		err := f.store.Pool().QueryRow(t.Context(),
			"SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database WHERE d.datname = current_database() AND NOT granted",
		).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
	}
	leave()
	<-left
	time.Sleep(100 * time.Millisecond) // the server learns about it from the network
	if err := lock.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Now the lease is granted to a worker that does not exist any more. It would last 10 seconds.
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(f.ctx(), 2*time.Second)
	defer cancel()
	resp, err := f.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "successor"})
	if err != nil || resp.Task == nil {
		t.Fatalf("the task is not available: %v, %v", resp, err)
	}
	if resp.Task.Attempt != 1 {
		t.Fatalf("attempt %d: a task that nobody has seen must not count as an attempt", resp.Task.Attempt)
	}
}

func TestWaitRun(t *testing.T) {
	f := setup(t, api.Config{PollInterval: 100 * time.Millisecond}, true)
	id := f.start("order-1", "order")
	ref := &pb.RunRef{RunId: id}

	resp, err := f.runs.WaitRun(f.ctx(), &pb.WaitRunRequest{Run: ref, TimeoutMs: 50})
	if err != nil || resp.Status != pb.RunStatus_RUN_STATUS_RUNNING {
		t.Fatalf("got %v, %v", resp, err)
	}
	done := make(chan *pb.WaitRunResponse, 1)
	go func() {
		resp, _ := f.runs.WaitRun(f.ctx(), &pb.WaitRunRequest{Run: ref})
		done <- resp
	}()
	f.complete(`{"ticket":"T-1"}`)
	if resp := <-done; resp.GetStatus() != pb.RunStatus_RUN_STATUS_COMPLETED || string(resp.GetResult()) != `{"ticket":"T-1"}` {
		t.Fatalf("got %v", resp)
	}
}

func TestShutdownEndsWaitingPolls(t *testing.T) {
	f := setup(t, api.Config{}, false)
	done := make(chan error, 1)
	go func() {
		_, err := f.tasks.PollWorkflowTask(f.ctx(), &pb.PollWorkflowTaskRequest{TaskQueue: "q", WorkerId: "w"})
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	started := time.Now()
	f.shut()
	if err := <-done; err != nil {
		t.Fatalf("the waiting poll failed: %v", err)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("shutdown took %s", took)
	}
}

func TestListRuns(t *testing.T) {
	f := setup(t, api.Config{}, false)
	first := f.start("order-1", "order")
	f.complete(`null`)
	middle := time.Now()
	time.Sleep(2 * time.Millisecond)
	second := f.start("order-2", "order")
	third := f.start("refund-1", "refund")

	list := func(req *pb.ListRunsRequest) []string {
		t.Helper()
		var ids []string
		for {
			resp, err := f.runs.ListRuns(f.ctx(), req)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range resp.Runs {
				ids = append(ids, r.RunId)
			}
			if resp.NextPageToken == "" {
				return ids
			}
			req.PageToken = resp.NextPageToken
		}
	}
	for name, c := range map[string]struct {
		req  *pb.ListRunsRequest
		want []string
	}{
		"all, newest first":  {&pb.ListRunsRequest{}, []string{third, second, first}},
		"one run per page":   {&pb.ListRunsRequest{PageSize: 1}, []string{third, second, first}},
		"by status":          {&pb.ListRunsRequest{Status: pb.RunStatus_RUN_STATUS_COMPLETED}, []string{first}},
		"by type":            {&pb.ListRunsRequest{WorkflowType: "order"}, []string{second, first}},
		"by workflow id":     {&pb.ListRunsRequest{WorkflowId: "order-2"}, []string{second}},
		"created after":      {&pb.ListRunsRequest{CreatedAfter: timestamppb.New(middle)}, []string{third, second}},
		"created before":     {&pb.ListRunsRequest{CreatedBefore: timestamppb.New(middle)}, []string{first}},
		"by status and type": {&pb.ListRunsRequest{Status: pb.RunStatus_RUN_STATUS_RUNNING, WorkflowType: "order"}, []string{second}},
	} {
		if got := list(c.req); fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
	if _, err := f.runs.ListRuns(f.ctx(), &pb.ListRunsRequest{PageToken: "garbage"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a broken page token gives %v", err)
	}
}
