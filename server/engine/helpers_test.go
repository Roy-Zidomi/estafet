package engine_test

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/internal/testdb"
	"github.com/Roy-Zidomi/estafet/server/store"
)

const queue = "test"

// fixture is an engine on a new database, with helpers that fail the test on unexpected errors.
type fixture struct {
	*engine.Engine
	t     *testing.T
	store *store.Store
}

func setup(t *testing.T, cfg engine.Config) *fixture {
	t.Helper()
	t.Parallel()
	s := testdb.New(t)
	return &fixture{Engine: engine.New(s, cfg), t: t, store: s}
}

func must[T any](t *testing.T) func(value T, err error) T {
	return func(value T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return value
	}
}

func (f *fixture) ok(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatalf("unexpected error: %v", err)
	}
}

// start starts a run and returns its id.
func (f *fixture) start(workflowID string) uuid.UUID {
	f.t.Helper()
	id, created, err := f.StartRun(f.t.Context(), engine.StartRequest{WorkflowID: workflowID, WorkflowType: "test", TaskQueue: queue})
	f.ok(err)
	if !created {
		f.t.Fatalf("run %s already existed", workflowID)
	}
	return id
}

func (f *fixture) leaseWorkflow(worker string) *engine.WorkflowTask {
	f.t.Helper()
	task := must[*engine.WorkflowTask](f.t)(f.LeaseWorkflowTask(f.t.Context(), queue, worker))
	if task == nil {
		f.t.Fatal("no workflow task available")
	}
	return task
}

func (f *fixture) leaseActivity(worker string) *engine.ActivityTask {
	f.t.Helper()
	task := must[*engine.ActivityTask](f.t)(f.LeaseActivityTask(f.t.Context(), queue, worker))
	if task == nil {
		f.t.Fatal("no activity task available")
	}
	return task
}

func leaseOf(t *store.Task) engine.Lease {
	return engine.Lease{RunID: t.RunID, TaskID: t.ID, Token: *t.LeaseToken}
}

// decide completes the next workflow task with the given commands.
func (f *fixture) decide(cmds ...engine.Command) {
	f.t.Helper()
	task := f.leaseWorkflow("w1")
	rejected, err := f.CompleteWorkflowTask(f.t.Context(), leaseOf(&task.Task), task.LastEventID, cmds)
	f.ok(err)
	if rejected {
		f.t.Fatal("commands were rejected because of unseen events")
	}
}

func options(change func(o *engine.ActivityOptions)) engine.ActivityOptions {
	o := engine.ActivityOptions{StartToCloseMS: 60_000, Retry: engine.RetryPolicy{InitialIntervalMS: 1, MaxIntervalMS: 1}}
	if change != nil {
		change(&o)
	}
	return o
}

func schedule(id int64, change func(o *engine.ActivityOptions)) engine.Command {
	return engine.ScheduleActivity{ActivityID: id, ActivityType: "step", Options: options(change)}
}

func (f *fixture) run(id uuid.UUID) store.Run {
	f.t.Helper()
	return must[store.Run](f.t)(f.store.GetRun(f.t.Context(), id))
}

// history returns all events and checks that they are numbered 1, 2, 3, ... (J-2).
func (f *fixture) history(id uuid.UUID) []store.Event {
	f.t.Helper()
	var all []store.Event
	for {
		events, more, err := f.History(f.t.Context(), engine.RunRef{RunID: id}, int64(len(all)), 0)
		f.ok(err)
		all = append(all, events...)
		if !more {
			break
		}
	}
	for i, e := range all {
		if e.EventID != int64(i+1) {
			f.t.Fatalf("event %d has the number %d", i+1, e.EventID)
		}
	}
	if next := f.run(id).NextEventID; next != int64(len(all)+1) {
		f.t.Fatalf("next_event_id is %d after %d events", next, len(all))
	}
	return all
}

func types(events []store.Event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.Type
	}
	return out
}

func count(events []store.Event, eventType string) int {
	n := 0
	for _, e := range events {
		if e.Type == eventType {
			n++
		}
	}
	return n
}

func payload[T any](t *testing.T, e store.Event) T {
	t.Helper()
	var p T
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		t.Fatalf("payload of event %d: %v", e.EventID, err)
	}
	return p
}

func wantErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

// inParallel calls fn n times at the same moment.
func inParallel(n int, fn func(i int)) {
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	ready.Add(n)
	for i := range n {
		done.Go(func() {
			ready.Done()
			<-start
			fn(i)
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
}

// pass moves all open tasks into the past, as if d had gone by. Tests that use it do not depend on how fast the machine is.
func (f *fixture) pass(d time.Duration) {
	f.t.Helper()
	_, err := f.store.Pool().Exec(f.t.Context(), `UPDATE tasks SET created_at = created_at - $1::interval, available_at = available_at - $1::interval,
		started_at = started_at - $1::interval, lease_expires_at = lease_expires_at - $1::interval, start_deadline = start_deadline - $1::interval`, d)
	f.ok(err)
}

// expireLease lets the lease of a task run out without waiting for it.
func (f *fixture) expireLease(t *store.Task) {
	f.t.Helper()
	_, err := f.store.Pool().Exec(f.t.Context(),
		"UPDATE tasks SET lease_expires_at = clock_timestamp() - interval '1 millisecond' WHERE id = $1", t.ID)
	f.ok(err)
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
