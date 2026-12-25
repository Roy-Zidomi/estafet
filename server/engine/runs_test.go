package engine_test

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func TestM01_StartingAnOpenWorkflowIDReturnsTheExistingRun(t *testing.T) {
	f := setup(t, engine.Config{})
	first := f.start("order-1")

	second, created, err := f.StartRun(t.Context(), engine.StartRequest{WorkflowID: "order-1", WorkflowType: "test", TaskQueue: queue})
	f.ok(err)
	if second != first || created {
		t.Fatalf("got run %s (created=%v), want the existing run %s", second, created, first)
	}

	// Once the run has closed, the workflow id is free again.
	f.decide(engine.CompleteRun{})
	if third := f.start("order-1"); third == first {
		t.Fatal("a closed run was returned instead of a new one")
	}
}

func TestM01_ConcurrentStartsCreateOneRun(t *testing.T) {
	f := setup(t, engine.Config{})
	var created atomic.Int32
	ids := make([]uuid.UUID, 20)
	inParallel(len(ids), func(i int) {
		id, isNew, err := f.StartRun(t.Context(), engine.StartRequest{WorkflowID: "same", WorkflowType: "test", TaskQueue: queue})
		if err != nil {
			t.Error(err)
		}
		if isNew {
			created.Add(1)
		}
		ids[i] = id
	})
	if len(slices.Compact(ids)) != 1 || created.Load() != 1 {
		t.Fatalf("%d runs were created: %v", created.Load(), ids)
	}
}

func TestJ1_RetriedStartReturnsTheSameRunEvenAfterItHasClosed(t *testing.T) {
	f := setup(t, engine.Config{})
	request := engine.StartRequest{WorkflowID: "order-1", WorkflowType: "test", TaskQueue: queue, RequestID: "call-1"}
	first, _, err := f.StartRun(t.Context(), request)
	f.ok(err)
	f.decide(engine.CompleteRun{Result: json.RawMessage(`"done"`)})

	// The client never saw the first answer and repeats the call.
	again, created, err := f.StartRun(t.Context(), request)
	f.ok(err)
	if again != first || !created {
		t.Fatalf("got run %s (created=%v), want the same answer as the first time: %s", again, created, first)
	}
}

func TestM02_NothingIsStoredWhenATransactionFails(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	task := f.leaseWorkflow("w1")
	before := f.history(id)

	// The first command is fine, the second is not. The history, the tasks and the lease must stay as they were.
	_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID,
		[]engine.Command{schedule(1, nil), schedule(7, nil)})
	var invalid *engine.InvalidError
	if !errors.As(err, &invalid) || !strings.Contains(err.Error(), "activity_id is 7, expected 2") {
		t.Fatalf("unexpected error: %v", err)
	}
	if after := f.history(id); len(after) != len(before) {
		t.Fatalf("history changed: %v", types(after))
	}
	tasks := must[[]store.Task](t)(f.store.OpenTasks(t.Context(), id))
	if len(tasks) != 1 || tasks[0].Kind != store.KindWorkflow || *tasks[0].LeaseToken != *task.Task.LeaseToken {
		t.Fatalf("tasks changed: %+v", tasks)
	}

	// The worker still holds the lease and can correct its answer.
	_, err = f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{schedule(1, nil)})
	f.ok(err)
}

func TestM11_PayloadsAreLimitedTo1MB(t *testing.T) {
	f := setup(t, engine.Config{})
	text := func(bytes int) json.RawMessage { return json.RawMessage(`"` + strings.Repeat("x", bytes-2) + `"`) }

	_, _, err := f.StartRun(t.Context(), engine.StartRequest{
		WorkflowID: "big", WorkflowType: "test", TaskQueue: queue, Input: text(engine.MaxPayloadBytes),
	})
	f.ok(err)

	var invalid *engine.InvalidError
	_, _, err = f.StartRun(t.Context(), engine.StartRequest{
		WorkflowID: "too-big", WorkflowType: "test", TaskQueue: queue, Input: text(engine.MaxPayloadBytes + 1),
	})
	if !errors.As(err, &invalid) || err.Error() != "input has 1048577 bytes, the limit is 1048576 bytes (1 MB)" {
		t.Fatalf("unexpected error: %v", err)
	}

	f.decide(schedule(1, nil))
	task := f.leaseActivity("w1")
	err = f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), text(engine.MaxPayloadBytes+1))
	if !errors.As(err, &invalid) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPayloadsMustBeValidJSON(t *testing.T) {
	f := setup(t, engine.Config{})
	for _, input := range []string{`{`, `{"a":1} x`, "\"\xff\"", "\"\x00\""} {
		var invalid *engine.InvalidError
		_, _, err := f.StartRun(t.Context(), engine.StartRequest{
			WorkflowID: "x", WorkflowType: "test", TaskQueue: queue, Input: json.RawMessage(input),
		})
		if !errors.As(err, &invalid) {
			t.Errorf("input %q: unexpected error: %v", input, err)
		}
	}
}

func TestPayloadsAreStoredUnchanged(t *testing.T) {
	f := setup(t, engine.Config{})
	// Key order, duplicate-looking keys, HTML characters, an escaped NUL and a number beyond float64.
	const value = `{"z":1,"a":"<b> & \u0000","n":123456789012345678901234567890}`
	id, _, err := f.StartRun(t.Context(), engine.StartRequest{
		WorkflowID: "x", WorkflowType: "test", TaskQueue: queue, Input: json.RawMessage(value),
	})
	f.ok(err)
	if got := string(f.run(id).Input); got != value {
		t.Errorf("run: got %s", got)
	}
	if got := string(payload[engine.RunStarted](t, f.history(id)[0]).Input); got != value {
		t.Errorf("event: got %s", got)
	}
	f.decide(schedule(1, nil))
	task := f.leaseActivity("w1")
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), json.RawMessage(value)))
	// Reporting again must recognise the lease although the history contains a NUL escape.
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), json.RawMessage(value)))
	if got := string(payload[engine.ActivityCompleted](t, f.history(id)[3]).Result); got != value {
		t.Errorf("result: got %s", got)
	}
}

func TestM11_AFullHistoryFailsTheRunWithAClearMessage(t *testing.T) {
	const limit = 10
	f := setup(t, engine.Config{MaxHistoryEvents: limit})
	id := f.start("loop")
	activity := int64(0)
	for f.run(id).Status == store.StatusRunning {
		activity++
		task := f.leaseWorkflow("w1")
		_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{schedule(activity, nil)})
		if err != nil {
			wantErr(t, err, engine.ErrRunClosed)
			break
		}
		a := f.leaseActivity("w1")
		if err := f.CompleteActivityTask(t.Context(), leaseOf(&a.Task), nil); err != nil {
			wantErr(t, err, engine.ErrRunClosed)
		}
	}
	events := f.history(id)
	last := events[len(events)-1]
	if len(events) > limit || last.Type != engine.TypeRunFailed {
		t.Fatalf("got %d events, the last one is %s", len(events), last.Type)
	}
	failure := payload[engine.RunFailed](t, last).Failure
	if failure.Type != "HistoryLimitExceeded" || !strings.Contains(failure.Message, "limit of 10 events") {
		t.Fatalf("unclear failure: %+v", failure)
	}
	if tasks := must[[]store.Task](t)(f.store.OpenTasks(t.Context(), id)); len(tasks) != 0 {
		t.Fatalf("%d tasks are left", len(tasks))
	}
}

func TestHistoryCannotBeChanged(t *testing.T) {
	f := setup(t, engine.Config{})
	f.start("order-1")
	for _, sql := range []string{"UPDATE history_events SET type = 'x'", "DELETE FROM history_events"} {
		if _, err := f.store.Pool().Exec(t.Context(), sql); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestHistoryIsPagedBySize(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	big := json.RawMessage(`"` + strings.Repeat("x", 700_000) + `"`)
	for i := int64(1); i <= 3; i++ {
		f.decide(schedule(i, nil))
		task := f.leaseActivity("w1")
		f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), big))
	}
	first, more, err := f.History(t.Context(), engine.RunRef{RunID: id}, 0, 0)
	f.ok(err)
	if !more || len(first) >= 10 {
		t.Fatalf("got all %d events in one page of more than 2 MB", len(first))
	}
	if all := f.history(id); len(all) != 10 {
		t.Fatalf("got %d events, want 10: %v", len(all), types(all))
	}
}

func TestMigrationsCanRunConcurrently(t *testing.T) {
	f := setup(t, engine.Config{})
	inParallel(5, func(int) {
		if err := f.store.Migrate(t.Context()); err != nil {
			t.Error(err)
		}
	})
}
