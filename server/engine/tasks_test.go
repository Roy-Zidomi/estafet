package engine_test

import (
	"encoding/json"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func TestARunWithTwoActivities(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil))
	first := f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&first.Task), json.RawMessage(`1`)))
	f.decide(schedule(2, nil))
	second := f.leaseActivity("w2")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&second.Task), json.RawMessage(`2`)))
	f.decide(engine.CompleteRun{Result: json.RawMessage(`3`)})

	want := []string{
		"RunStarted", "WorkflowTaskCompleted", "ActivityScheduled", "ActivityCompleted",
		"WorkflowTaskCompleted", "ActivityScheduled", "ActivityCompleted", "WorkflowTaskCompleted", "RunCompleted",
	}
	if got := types(f.history(id)); !slices.Equal(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	run := f.run(id)
	if run.Status != store.StatusCompleted || string(run.Result) != "3" || run.ClosedAt == nil {
		t.Fatalf("unexpected run: %+v", run)
	}
	if first.IdempotencyKey() != id.String()+":1" || second.IdempotencyKey() != id.String()+":2" {
		t.Fatalf("idempotency keys: %s, %s", first.IdempotencyKey(), second.IdempotencyKey())
	}
}

func TestM03_ATaskIsLeasedToOneWorkerAtATime(t *testing.T) {
	f := setup(t, engine.Config{})
	const runs = 30
	for i := range runs {
		f.start("order-" + string(rune('A'+i)))
	}
	var mu sync.Mutex
	holders := map[uuid.UUID][]string{}
	inParallel(10, func(i int) {
		worker := "w" + string(rune('0'+i))
		for {
			task, err := f.LeaseWorkflowTask(t.Context(), queue, worker)
			if err != nil {
				t.Error(err)
				return
			}
			if task == nil {
				return
			}
			mu.Lock()
			holders[task.Task.ID] = append(holders[task.Task.ID], worker)
			mu.Unlock()
		}
	})
	if len(holders) != runs {
		t.Errorf("%d tasks were leased, want %d", len(holders), runs)
	}
	for id, workers := range holders {
		if len(workers) != 1 {
			t.Errorf("task %s was given to %v", id, workers)
		}
	}
}

func TestJ2_ConcurrentWritersProduceContiguousEventNumbers(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("fan-out")
	const activities = 40
	var cmds []engine.Command
	for i := int64(1); i <= activities; i++ {
		cmds = append(cmds, schedule(i, nil))
	}
	f.decide(cmds...)

	inParallel(10, func(int) {
		for {
			task, err := f.LeaseActivityTask(t.Context(), queue, "w")
			if err != nil {
				t.Error(err)
				return
			}
			if task == nil {
				return
			}
			if err := f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), nil); err != nil {
				t.Error(err)
			}
		}
	})
	events := f.history(id) // checks the numbers
	if n := count(events, engine.TypeActivityCompleted); n != activities {
		t.Fatalf("%d results recorded, want %d", n, activities)
	}
}

func TestJ3_ConcurrentReportsOfOneAttemptAreRecordedOnce(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil))
	task := f.leaseActivity("w1")
	inParallel(10, func(int) {
		// All of them are the same report, sent again because an answer got lost. All of them succeed.
		if err := f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), json.RawMessage(`"ok"`)); err != nil {
			t.Error(err)
		}
	})
	if n := count(f.history(id), engine.TypeActivityCompleted); n != 1 {
		t.Fatalf("the result was recorded %d times", n)
	}
}

func TestJ5_M04_ALateResultIsRejected(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil))

	slow := f.leaseActivity("slow")
	f.expireLease(&slow.Task)
	// The lease is over, although nobody else has the task yet.
	wantErr(t, f.CompleteActivityTask(t.Context(), leaseOf(&slow.Task), json.RawMessage(`"slow"`)), engine.ErrLeaseLost)

	if n := must[int](t)(f.ReapExpiredLeases(t.Context(), 10)); n != 1 {
		t.Fatalf("%d leases reaped, want 1", n)
	}
	var fast *engine.ActivityTask
	eventually(t, "the second attempt", func() bool {
		fast = must[*engine.ActivityTask](t)(f.LeaseActivityTask(t.Context(), queue, "fast"))
		return fast != nil
	})
	if fast.Task.Attempt != 2 || fast.IdempotencyKey() != slow.IdempotencyKey() {
		t.Fatalf("attempt %d with key %s, want attempt 2 with key %s", fast.Task.Attempt, fast.IdempotencyKey(), slow.IdempotencyKey())
	}
	// Now the task belongs to someone else.
	wantErr(t, f.CompleteActivityTask(t.Context(), leaseOf(&slow.Task), json.RawMessage(`"slow"`)), engine.ErrLeaseLost)
	_, err := f.FailActivityTask(t.Context(), leaseOf(&slow.Task), engine.Failure{Type: "Late"}, false)
	wantErr(t, err, engine.ErrLeaseLost)
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&fast.Task), json.RawMessage(`"fast"`)))
	// And now it is finished.
	wantErr(t, f.CompleteActivityTask(t.Context(), leaseOf(&slow.Task), json.RawMessage(`"slow"`)), engine.ErrLeaseLost)

	events := f.history(id)
	if n := count(events, engine.TypeActivityCompleted); n != 1 {
		t.Fatalf("%d results recorded", n)
	}
	if got := string(payload[engine.ActivityCompleted](t, events[3]).Result); got != `"fast"` {
		t.Fatalf("recorded result: %s", got)
	}
}

func TestJ5_M04_LateDecisionsAreRejected(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	slow := f.leaseWorkflow("slow")
	f.expireLease(&slow.Task)
	must[int](t)(f.ReapExpiredLeases(t.Context(), 10))
	fast := f.leaseWorkflow("fast")
	if fast.Task.Attempt != 2 {
		t.Fatalf("attempt %d, want 2", fast.Task.Attempt)
	}
	_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&slow.Task), slow.LastEventID, []engine.Command{schedule(1, nil)})
	wantErr(t, err, engine.ErrLeaseLost)
	wantErr(t, f.FailWorkflowTask(t.Context(), leaseOf(&slow.Task), engine.Failure{}, false), engine.ErrLeaseLost)
	_, err = f.CompleteWorkflowTask(t.Context(), leaseOf(&fast.Task), fast.LastEventID, []engine.Command{schedule(1, nil)})
	f.ok(err)
	// The next workflow task of the same run must not be reachable with an old lease either.
	a := f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&a.Task), nil))
	_, err = f.CompleteWorkflowTask(t.Context(), leaseOf(&slow.Task), 4, []engine.Command{schedule(2, nil)})
	wantErr(t, err, engine.ErrLeaseLost)
	if n := count(f.history(id), engine.TypeActivityScheduled); n != 1 {
		t.Fatalf("%d activities scheduled, want 1", n)
	}
}

func TestARepeatedDecisionReportSucceedsWithoutEffect(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	task := f.leaseWorkflow("w1")
	for range 3 {
		rejected, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{schedule(1, nil)})
		f.ok(err)
		if rejected {
			t.Fatal("rejected")
		}
	}
	if got := types(f.history(id)); len(got) != 3 {
		t.Fatalf("the decisions were recorded more than once: %v", got)
	}
}

func TestM08_ClosingIsRefusedWhileThereAreUnseenEvents(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil), schedule(2, nil))
	first, second := f.leaseActivity("w1"), f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&first.Task), nil))

	// The worker decides to close the run after the first result. Meanwhile the second result arrives.
	task := f.leaseWorkflow("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&second.Task), nil))
	before := f.history(id)
	rejected, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{engine.CompleteRun{}})
	f.ok(err)
	if !rejected {
		t.Fatal("the run was closed although the worker had not seen the last event")
	}
	if after := f.history(id); len(after) != len(before) {
		t.Fatalf("a refused decision left a trace: %v", types(after))
	}

	// The task is available again right away, and the next worker sees everything.
	again := f.leaseWorkflow("w2")
	if again.LastEventID != task.LastEventID+1 {
		t.Fatalf("last event is %d, want %d", again.LastEventID, task.LastEventID+1)
	}
	rejected, err = f.CompleteWorkflowTask(t.Context(), leaseOf(&again.Task), again.LastEventID, []engine.Command{engine.CompleteRun{}})
	f.ok(err)
	if rejected || f.run(id).Status != store.StatusCompleted {
		t.Fatal("the run should be closed now")
	}
}

func TestEventsDuringADecisionLeadToAnotherRound(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil), schedule(2, nil))
	first, second := f.leaseActivity("w1"), f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&first.Task), nil))
	task := f.leaseWorkflow("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&second.Task), nil))

	// Decisions that keep the run open are accepted, and the boundary shows that event 6 was not known.
	_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{schedule(3, nil)})
	f.ok(err)
	events := f.history(id)
	boundary := payload[engine.WorkflowTaskCompleted](t, events[6])
	if boundary.LastSeenEventID != 5 {
		t.Fatalf("last seen event is %d, want 5: %v", boundary.LastSeenEventID, types(events))
	}
	if next := f.leaseWorkflow("w1"); next.LastEventID != 8 {
		t.Fatalf("the next round sees %d events, want 8", next.LastEventID)
	}
}

func TestAFailedWorkflowTaskKeepsTheRunOpen(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	task := f.leaseWorkflow("w1")
	f.ok(f.FailWorkflowTask(t.Context(), leaseOf(&task.Task), engine.Failure{Type: "NondeterminismError", Message: "event 3 differs"}, false))

	tasks := must[[]store.Task](t)(f.store.OpenTasks(t.Context(), id))
	if len(tasks) != 1 || tasks[0].Attempt != 2 || tasks[0].LeaseToken != nil {
		t.Fatalf("unexpected tasks: %+v", tasks)
	}
	var failure engine.Failure
	f.ok(json.Unmarshal(tasks[0].LastFailure, &failure))
	if failure.Message != "event 3 differs" {
		t.Fatalf("stored failure: %+v", failure)
	}
	if f.run(id).Status != store.StatusRunning || len(f.history(id)) != 1 {
		t.Fatal("a failed workflow task must not change the run")
	}
	eventually(t, "the next attempt", func() bool {
		next := must[*engine.WorkflowTask](t)(f.LeaseWorkflowTask(t.Context(), queue, "w2"))
		return next != nil && next.Task.Attempt == 2
	})
}

func TestAReleasedWorkflowTaskIsAvailableAtOnce(t *testing.T) {
	f := setup(t, engine.Config{})
	f.start("order-1")
	task := f.leaseWorkflow("w1")
	f.ok(f.FailWorkflowTask(t.Context(), leaseOf(&task.Task), engine.Failure{}, true))
	if next := f.leaseWorkflow("w2"); next.Task.Attempt != 1 {
		t.Fatalf("attempt %d, want 1", next.Task.Attempt)
	}
}

func TestClosingARunDropsItsOpenWork(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, nil), schedule(2, nil))
	first, second := f.leaseActivity("w1"), f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&first.Task), nil))
	f.decide(engine.CompleteRun{})
	wantErr(t, f.CompleteActivityTask(t.Context(), leaseOf(&second.Task), nil), engine.ErrLeaseLost)
	events := f.history(id)
	if last := events[len(events)-1].Type; last != engine.TypeRunCompleted {
		t.Fatalf("the last event is %s", last)
	}
}
