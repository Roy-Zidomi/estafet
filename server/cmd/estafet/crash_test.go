package main_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Roy-Zidomi/estafet/server/engine"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
	"github.com/Roy-Zidomi/estafet/server/internal/testdb"
	"github.com/Roy-Zidomi/estafet/server/store"
)

// These tests run the real server process and kill it with SIGKILL right before and right after the commit of every
// transaction, as described in the failure analysis in docs/ARCHITECTURE.md. Then the caller repeats its call, and the
// database has to look exactly as if nothing had happened.

const (
	apiKey = "crash-test"
	queue  = "q"
)

var buildDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "estafet-crash-")
	if err != nil {
		panic(err)
	}
	buildDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// binary builds the server with failpoints, once.
var binary = sync.OnceValues(func() (string, error) {
	path := filepath.Join(buildDir, "estafet")
	out, err := exec.Command("go", "build", "-tags", "failpoint", "-o", path, ".").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w\n%s", err, out)
	}
	return path, nil
})

// world is a database with whatever servers the test starts on it.
type world struct {
	t      *testing.T
	url    string
	store  *store.Store
	engine *engine.Engine // prepares the state before the crash, without a server
}

func newWorld(t *testing.T) *world {
	t.Helper()
	url := testdb.URL(t)
	s, err := store.Open(t.Context(), url, 5)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return &world{t: t, url: url, store: s, engine: engine.New(s, engine.Config{WorkflowTaskLease: time.Minute})}
}

type server struct {
	runs  pb.ClientServiceClient
	tasks pb.WorkerServiceClient
	exit  chan error
	stop  func()
}

// startServer runs the server until it is stopped or reaches the failpoint.
func (w *world) startServer(failpoint string) *server {
	w.t.Helper()
	path, err := binary()
	if err != nil {
		w.t.Fatalf("build: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		w.t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()

	var log bytes.Buffer
	cmd := exec.Command(path, "serve")
	cmd.Env = append(os.Environ(),
		"ESTAFET_DATABASE_URL="+w.url, "ESTAFET_API_KEYS="+apiKey, "ESTAFET_LISTEN="+address,
		"ESTAFET_SCAN_INTERVAL=20ms", "ESTAFET_POLL_TIMEOUT=2s", "ESTAFET_WORKFLOW_TASK_LEASE=1m", "ESTAFET_FAILPOINT="+failpoint)
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		w.t.Fatal(err)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		w.t.Fatal(err)
	}
	s := &server{runs: pb.NewClientServiceClient(conn), tasks: pb.NewWorkerServiceClient(conn), exit: make(chan error, 1)}
	go func() { s.exit <- cmd.Wait() }()
	var once sync.Once
	s.stop = func() {
		once.Do(func() {
			_ = conn.Close()
			_ = cmd.Process.Kill()
		})
	}
	w.t.Cleanup(func() {
		s.stop()
		if w.t.Failed() {
			w.t.Logf("log of the server with failpoint %q:\n%s", failpoint, log.String())
		}
	})
	return s
}

// wantCrash checks that the server has killed itself at the failpoint.
func (s *server) wantCrash(t *testing.T) {
	t.Helper()
	select {
	case err := <-s.exit:
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("the server ended with %v, want SIGKILL", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the server did not reach the failpoint")
	}
}

func callContext(t *testing.T) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey), cancel
}

// call makes one call and describes the answer. It waits until the server is up.
func call[Req, Res any](t *testing.T, method func(context.Context, *Req, ...grpc.CallOption) (*Res, error), req *Req) (string, error) {
	t.Helper()
	ctx, cancel := callContext(t)
	defer cancel()
	resp, err := method(ctx, req, grpc.WaitForReady(true))
	if err != nil {
		return "error " + status.Code(err).String(), err
	}
	return normalize(fmt.Sprint(resp)), nil
}

var (
	uuids = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	times = regexp.MustCompile(`\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d[^" ]*`)
	// The text format of Protobuf inserts random spaces on purpose.
	spaces   = regexp.MustCompile(` +`)
	leaseMSs = regexp.MustCompile(`lease_ms:\d+`)
)

// normalize replaces everything that differs between two executions of the same operation.
func normalize(s string) string {
	seen := map[string]string{}
	s = uuids.ReplaceAllStringFunc(s, func(id string) string {
		if seen[id] == "" {
			seen[id] = fmt.Sprintf("<id %d>", len(seen)+1)
		}
		return seen[id]
	})
	return leaseMSs.ReplaceAllString(spaces.ReplaceAllString(times.ReplaceAllString(s, "<time>"), " "), "lease_ms:<n>")
}

// snapshot describes the content of the database without ids and times.
func (w *world) snapshot() string {
	w.t.Helper()
	var out strings.Builder
	for _, q := range []struct{ name, sql string }{
		{"run", `SELECT workflow_id, status, next_event_id, last_activity_id, last_timer_id, cancel_requested, result, failure,
			closed_at IS NOT NULL AS closed FROM runs ORDER BY workflow_id, created_at`},
		{"event", `SELECT r.workflow_id, e.event_id, e.type, e.payload, e.lease_token IS NOT NULL AS reported
			FROM history_events e JOIN runs r ON r.id = e.run_id ORDER BY r.created_at, e.event_id`},
		{"timer", `SELECT r.workflow_id, t.timer_id, t.status, t.started_event_id FROM timers t JOIN runs r ON r.id = t.run_id
			ORDER BY r.created_at, t.timer_id`},
		{"signal", `SELECT r.workflow_id, s.signal_id, s.event_id FROM signals s JOIN runs r ON r.id = s.run_id
			ORDER BY r.created_at, s.event_id`},
		{"task", `SELECT r.workflow_id, t.kind, t.activity_id, t.attempt, t.lease_token IS NOT NULL AS leased, t.worker_id, t.last_failure,
			t.previous_lease_token IS NOT NULL AS reported, t.cancel_requested, t.heartbeat_details, t.shielded
			FROM tasks t JOIN runs r ON r.id = t.run_id ORDER BY r.created_at, t.kind, t.activity_id`},
	} {
		rows, err := w.store.Pool().Query(w.t.Context(), "SELECT row_to_json(x)::text FROM ("+q.sql+") x")
		if err != nil {
			w.t.Fatalf("snapshot of %ss: %v", q.name, err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				w.t.Fatal(err)
			}
			fmt.Fprintf(&out, "%s %s\n", q.name, line)
		}
		if err := rows.Err(); err != nil {
			w.t.Fatalf("snapshot of %ss: %v", q.name, err)
		}
	}
	return normalize(out.String())
}

// state carries what an operation needs from its preparation.
type state struct {
	runID    string
	lease    *pb.TaskLease
	lastSeen int64
}

// operation is one transaction of the server.
type operation struct {
	// name is the prefix of its failpoints.
	name string
	// variant tells operations with the same name apart.
	variant string
	// prepare creates the state before the operation.
	prepare func(w *world) state
	// call performs the operation. It is nil if a background loop does it.
	call func(t *testing.T, s *server, st state) (string, error)
	// afterRetry is the answer to a call that is repeated after the commit, if it differs from the first answer.
	afterRetry string
}

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) start() uuid.UUID {
	w.t.Helper()
	id, _, err := w.engine.StartRun(w.t.Context(), engine.StartRequest{
		WorkflowID: "order", WorkflowType: "test", TaskQueue: queue, RequestID: "first",
	})
	w.must(err)
	return id
}

func taskLease(t *store.Task) *pb.TaskLease {
	return &pb.TaskLease{RunId: t.RunID.String(), TaskId: t.ID.String(), LeaseToken: t.LeaseToken.String()}
}

func engineLease(t *store.Task) engine.Lease {
	return engine.Lease{RunID: t.RunID, TaskID: t.ID, Token: *t.LeaseToken}
}

func (w *world) leaseWorkflow() (state, *engine.WorkflowTask) {
	w.t.Helper()
	task, err := w.engine.LeaseWorkflowTask(w.t.Context(), queue, "w1")
	w.must(err)
	if task == nil {
		w.t.Fatal("no workflow task")
	}
	return state{runID: task.Task.RunID.String(), lease: taskLease(&task.Task), lastSeen: task.LastEventID}, task
}

// decide completes the next workflow task.
func (w *world) decide(cmds ...engine.Command) {
	w.t.Helper()
	_, task := w.leaseWorkflow()
	_, err := w.engine.CompleteWorkflowTask(w.t.Context(), engineLease(&task.Task), task.LastEventID, cmds)
	w.must(err)
}

func (w *world) signal(id string) {
	w.t.Helper()
	_, _, err := w.engine.SignalRun(w.t.Context(), engine.RunRef{WorkflowID: "order"}, "wake", id, nil)
	w.must(err)
}

// scheduled starts a run and lets it ask for one activity.
func (w *world) scheduled(change func(o *engine.ActivityOptions)) {
	w.t.Helper()
	w.start()
	options := engine.ActivityOptions{StartToCloseMS: 60_000, Retry: engine.RetryPolicy{InitialIntervalMS: 1, MaxIntervalMS: 1}}
	if change != nil {
		change(&options)
	}
	w.decide(engine.ScheduleActivity{ActivityID: 1, ActivityType: "step", Options: options})
}

func (w *world) leaseActivity() state {
	w.t.Helper()
	task, err := w.engine.LeaseActivityTask(w.t.Context(), queue, "w1")
	w.must(err)
	if task == nil {
		w.t.Fatal("no activity task")
	}
	return state{runID: task.Task.RunID.String(), lease: taskLease(&task.Task)}
}

func (w *world) expireLeases() {
	w.t.Helper()
	_, err := w.store.Pool().Exec(w.t.Context(), "UPDATE tasks SET lease_expires_at = now() WHERE lease_token IS NOT NULL")
	w.must(err)
}

func runningActivity(change func(o *engine.ActivityOptions)) func(w *world) state {
	return func(w *world) state {
		w.scheduled(change)
		return w.leaseActivity()
	}
}

func completeRun(result string) *pb.Command {
	return &pb.Command{Command: &pb.Command_CompleteRun{CompleteRun: &pb.CompleteRun{Result: []byte(result)}}}
}

var operations = []operation{
	{
		name:    "start_run",
		prepare: func(*world) state { return state{} },
		call: func(t *testing.T, s *server, _ state) (string, error) {
			return call(t, s.runs.StartRun, &pb.StartRunRequest{
				WorkflowId: "order", WorkflowType: "test", TaskQueue: queue, Input: []byte(`{"seat":7}`), RequestId: "first",
			})
		},
	},
	{
		name: "complete_workflow_task", variant: "schedules activities",
		prepare: func(w *world) state {
			w.start()
			st, _ := w.leaseWorkflow()
			return st
		},
		call: func(t *testing.T, s *server, st state) (string, error) {
			activity := func(id int64) *pb.Command {
				return &pb.Command{Command: &pb.Command_ScheduleActivity{ScheduleActivity: &pb.ScheduleActivity{
					ActivityId: id, ActivityType: "step", Input: []byte(`1`), Options: &pb.ActivityOptions{StartToCloseTimeoutMs: 60_000},
				}}}
			}
			return call(t, s.tasks.CompleteWorkflowTask, &pb.CompleteWorkflowTaskRequest{
				Lease: st.lease, LastSeenEventId: st.lastSeen, Commands: []*pb.Command{activity(1), activity(2)},
			})
		},
	},
	{
		name: "complete_workflow_task", variant: "closes the run",
		prepare: func(w *world) state {
			w.start()
			st, _ := w.leaseWorkflow()
			return st
		},
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.CompleteWorkflowTask, &pb.CompleteWorkflowTaskRequest{
				Lease: st.lease, LastSeenEventId: st.lastSeen, Commands: []*pb.Command{completeRun(`"done"`)},
			})
		},
	},
	{
		name: "fail_workflow_task",
		prepare: func(w *world) state {
			w.start()
			st, _ := w.leaseWorkflow()
			return st
		},
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.FailWorkflowTask, &pb.FailWorkflowTaskRequest{
				Lease: st.lease, Failure: &pb.Failure{Type: "NondeterminismError", Message: "event 3 differs"},
			})
		},
		afterRetry: "error Aborted", // harmless: the failure is already stored
	},
	{
		name:    "complete_activity_task",
		prepare: runningActivity(nil),
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.CompleteActivityTask, &pb.CompleteActivityTaskRequest{Lease: st.lease, Result: []byte(`"receipt"`)})
		},
	},
	{
		name: "fail_activity_task", variant: "with a retry",
		prepare: runningActivity(nil),
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.FailActivityTask, &pb.FailActivityTaskRequest{Lease: st.lease, Failure: &pb.Failure{Type: "Busy"}})
		},
	},
	{
		name: "fail_activity_task", variant: "for good",
		prepare: runningActivity(func(o *engine.ActivityOptions) { o.Retry.MaxAttempts = 1 }),
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.FailActivityTask, &pb.FailActivityTaskRequest{Lease: st.lease, Failure: &pb.Failure{Type: "Busy"}})
		},
	},
	{
		name: "complete_workflow_task", variant: "starts and cancels timers",
		prepare: func(w *world) state {
			w.start()
			w.decide(engine.StartTimer{TimerID: 1, DurationMS: 3_600_000})
			w.signal("first")
			st, _ := w.leaseWorkflow()
			return st
		},
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.CompleteWorkflowTask, &pb.CompleteWorkflowTaskRequest{
				Lease: st.lease, LastSeenEventId: st.lastSeen, Commands: []*pb.Command{
					{Command: &pb.Command_CancelTimer{CancelTimer: &pb.CancelTimer{TimerId: 1}}},
					{Command: &pb.Command_StartTimer{StartTimer: &pb.StartTimer{TimerId: 2, DurationMs: 3_600_000}}},
				},
			})
		},
	},
	{
		name:    "signal_run",
		prepare: func(w *world) state { return state{runID: w.start().String()} },
		call: func(t *testing.T, s *server, _ state) (string, error) {
			answer, err := call(t, s.runs.SignalRun, &pb.SignalRunRequest{
				Run: &pb.RunRef{WorkflowId: "order"}, SignalName: "paid", SignalId: "payment-7", Payload: []byte(`{"amount":5}`),
			})
			return strings.TrimSpace(strings.ReplaceAll(answer, "duplicate:true", "")), err // the retry may say so
		},
	},
	{
		name: "cancel_run",
		prepare: func(w *world) state {
			w.scheduled(nil)
			return state{}
		},
		call: func(t *testing.T, s *server, _ state) (string, error) {
			return call(t, s.runs.CancelRun, &pb.CancelRunRequest{Run: &pb.RunRef{WorkflowId: "order"}, Reason: "changed my mind"})
		},
	},
	{
		name: "fire_timer",
		prepare: func(w *world) state {
			w.start()
			w.decide(engine.StartTimer{TimerID: 1, DurationMS: 0})
			return state{}
		},
	},
	{
		name:    "heartbeat",
		prepare: runningActivity(func(o *engine.ActivityOptions) { o.HeartbeatMS = 30_000 }),
		call: func(t *testing.T, s *server, st state) (string, error) {
			return call(t, s.tasks.HeartbeatActivityTask, &pb.HeartbeatActivityTaskRequest{Lease: st.lease, Details: []byte(`{"page":7}`)})
		},
	},
	{
		name: "reap_lease", variant: "with a retry",
		prepare: func(w *world) state {
			st := runningActivity(nil)(w)
			w.expireLeases()
			return st
		},
	},
	{
		name: "reap_lease", variant: "for good",
		prepare: func(w *world) state {
			st := runningActivity(func(o *engine.ActivityOptions) { o.Retry.MaxAttempts = 1 })(w)
			w.expireLeases()
			return st
		},
	},
	{
		name: "fail_missed_start",
		prepare: func(w *world) state {
			w.scheduled(func(o *engine.ActivityOptions) { o.ScheduleToStartMS = 1 })
			time.Sleep(5 * time.Millisecond)
			return state{}
		},
	},
}

func (o operation) title() string { return strings.TrimSpace(o.name + " " + o.variant) }

// perform runs the operation on a healthy server and returns the answer.
func (o operation) perform(t *testing.T, w *world, st state) string {
	t.Helper()
	s := w.startServer("")
	defer s.stop()
	if o.call == nil {
		before := w.snapshot()
		w.waitFor("the background loop", func() bool { return w.snapshot() != before })
		return ""
	}
	answer, _ := o.call(t, s, st)
	return answer
}

func (w *world) waitFor(what string, done func() bool) {
	w.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			w.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestJ1_M02_AServerCrashAroundACommitLosesNothingAndRepeatsNothing(t *testing.T) {
	for _, o := range operations {
		t.Run(o.title(), func(t *testing.T) {
			t.Parallel()
			// What the database and the answer look like when nothing goes wrong.
			undisturbed := newWorld(t)
			wantAnswer := o.perform(t, undisturbed, o.prepare(undisturbed))
			want := undisturbed.snapshot()

			for _, point := range []string{"before_commit", "after_commit"} {
				t.Run(point, func(t *testing.T) {
					t.Parallel()
					w := newWorld(t)
					st := o.prepare(w)
					before := w.snapshot()
					if before == want {
						t.Fatal("the operation has no effect, so this test proves nothing")
					}

					victim := w.startServer(o.name + ":" + point)
					if o.call != nil {
						if answer, err := o.call(t, victim, st); err == nil {
							t.Fatalf("the call succeeded although the server crashed: %s", answer)
						}
					}
					victim.wantCrash(t)
					crashed := w.snapshot()
					switch {
					case point == "before_commit" && crashed != before:
						t.Fatalf("a part of the transaction was stored\nbefore:\n%s\nafter the crash:\n%s", before, crashed)
					case point == "after_commit" && crashed != want:
						t.Fatalf("a committed change is missing\nwant:\n%s\nafter the crash:\n%s", want, crashed)
					}

					// The caller repeats its call at another server. After a commit there is nothing left to do for a loop.
					if o.call != nil || point == "before_commit" {
						expected := wantAnswer
						if point == "after_commit" && o.afterRetry != "" {
							expected = o.afterRetry
						}
						if answer := o.perform(t, w, st); answer != expected {
							t.Errorf("the repeated call answered %q, want %q", answer, expected)
						}
					}
					if got := w.snapshot(); got != want {
						t.Errorf("the final state differs from an undisturbed execution\nwant:\n%s\ngot:\n%s", want, got)
					}
					w.finish()
				})
			}
		})
	}
}

// finish drives all open runs to the end, to show that nothing is stuck.
func (w *world) finish() {
	w.t.Helper()
	s := w.startServer("")
	defer s.stop()
	ctx, cancel := callContext(w.t)
	defer cancel()
	open := func() (n int) {
		w.must(w.store.Pool().QueryRow(ctx, "SELECT count(*) FROM runs WHERE status = 'running'").Scan(&n))
		return n
	}
	w.expireLeases()                                                                                 // whoever held a task before is gone
	_, err := w.store.Pool().Exec(ctx, "UPDATE timers SET fire_at = now() WHERE status = 'pending'") // and an hour has passed
	w.must(err)
	for open() > 0 {
		var pendingActivities int
		w.must(w.store.Pool().QueryRow(ctx, "SELECT count(*) FROM tasks WHERE kind = 'activity'").Scan(&pendingActivities))
		if pendingActivities > 0 {
			poll, err := s.tasks.PollActivityTask(ctx, &pb.PollActivityTaskRequest{TaskQueue: queue, WorkerId: "w2"}, grpc.WaitForReady(true))
			w.must(err)
			if poll.Task != nil {
				_, err = s.tasks.CompleteActivityTask(ctx, &pb.CompleteActivityTaskRequest{Lease: poll.Task.Lease})
				w.must(err)
			}
			continue
		}
		poll, err := s.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: queue, WorkerId: "w2"}, grpc.WaitForReady(true))
		w.must(err)
		if poll.Task != nil {
			_, err = s.tasks.CompleteWorkflowTask(ctx, &pb.CompleteWorkflowTaskRequest{
				Lease: poll.Task.Lease, LastSeenEventId: poll.Task.LastEventId, Commands: []*pb.Command{completeRun(`"done"`)},
			})
			w.must(err)
		}
	}
}

// A poll is different: the worker that asked never learns about its task, so the task comes back when the lease ends.
func TestM03_ATaskWhoseReplyWasLostComesBack(t *testing.T) {
	for _, point := range []string{"before_commit", "after_commit"} {
		for _, kind := range []store.TaskKind{store.KindWorkflow, store.KindActivity} {
			t.Run(point+" "+string(kind), func(t *testing.T) {
				t.Parallel()
				w := newWorld(t)
				if kind == store.KindWorkflow {
					w.start()
				} else {
					w.scheduled(func(o *engine.ActivityOptions) { o.StartToCloseMS = 500 })
				}
				poll := func(s *server) (attempt int32, found bool, err error) {
					ctx, cancel := callContext(t)
					defer cancel()
					if kind == store.KindWorkflow {
						resp, err := s.tasks.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{TaskQueue: queue, WorkerId: "w"}, grpc.WaitForReady(true))
						return resp.GetTask().GetAttempt(), resp.GetTask() != nil, err
					}
					resp, err := s.tasks.PollActivityTask(ctx, &pb.PollActivityTaskRequest{TaskQueue: queue, WorkerId: "w"}, grpc.WaitForReady(true))
					return resp.GetTask().GetAttempt(), resp.GetTask() != nil, err
				}
				victim := w.startServer("lease_task:" + point)
				if _, _, err := poll(victim); status.Code(err) != codes.Unavailable {
					t.Fatalf("got %v, want UNAVAILABLE", err)
				}
				victim.wantCrash(t)
				if kind == store.KindWorkflow && point == "after_commit" {
					// The lease of a workflow task lasts a minute in these tests.
					_, err := w.store.Pool().Exec(t.Context(), "UPDATE tasks SET lease_expires_at = now() + interval '300 ms'")
					w.must(err)
				}

				s := w.startServer("")
				var attempt int32
				w.waitFor("the task", func() bool {
					n, found, err := poll(s)
					w.must(err)
					attempt = n
					return found
				})
				want := int32(1)
				if point == "after_commit" {
					want = 2 // the lost lease counts as an attempt
				}
				if attempt != want {
					t.Fatalf("attempt %d, want %d", attempt, want)
				}
			})
		}
	}
}
