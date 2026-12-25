package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func byID(id uuid.UUID) engine.RunRef { return engine.RunRef{RunID: id} }

func (f *fixture) signal(id uuid.UUID, name, signalID string) (duplicate bool) {
	f.t.Helper()
	_, duplicate, err := f.SignalRun(f.t.Context(), byID(id), name, signalID, json.RawMessage(`true`))
	f.ok(err)
	return duplicate
}

func (f *fixture) cancel(id uuid.UUID) {
	f.t.Helper()
	must[uuid.UUID](f.t)(f.CancelRun(f.t.Context(), byID(id), "changed my mind"))
}

func (f *fixture) wantTypes(id uuid.UUID, want ...string) []store.Event {
	f.t.Helper()
	events := f.history(id)
	if got := types(events); !slices.Equal(got, want) {
		f.t.Fatalf("got  %v\nwant %v", got, want)
	}
	return events
}

// ---- Timers ----

func TestJ4_ATimerFiresOnceAndNeverEarly(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("sleeper")
	const timers = 40
	var cmds []engine.Command
	for i := int64(1); i <= timers; i++ {
		cmds = append(cmds, engine.StartTimer{TimerID: i, DurationMS: i * 10}) // 10 to 400 ms
	}
	f.decide(cmds...)
	// Three servers look for due timers all the time.
	var fired atomic.Int64
	inParallel(3, func(int) {
		for deadline := time.Now().Add(20 * time.Second); fired.Load() < timers && time.Now().Before(deadline); {
			n, err := f.FireTimers(t.Context(), 100)
			if err != nil {
				t.Error(err)
			}
			fired.Add(int64(n))
			time.Sleep(time.Millisecond)
		}
	})
	dueAt := map[int64]time.Time{}
	firedAt := map[int64]time.Time{}
	for _, e := range f.history(id) {
		switch e.Type {
		case engine.TypeTimerStarted:
			p := payload[engine.TimerStarted](t, e)
			dueAt[p.TimerID] = p.FireAt
			if want := e.CreatedAt.Add(time.Duration(p.DurationMS) * time.Millisecond); !p.FireAt.Equal(want) {
				t.Errorf("timer %d is due at %s, want %s", p.TimerID, p.FireAt, want)
			}
		case engine.TypeTimerFired:
			p := payload[engine.TimerFired](t, e)
			if _, again := firedAt[p.TimerID]; again {
				t.Errorf("timer %d fired twice", p.TimerID)
			}
			firedAt[p.TimerID] = e.CreatedAt
		}
	}
	if len(firedAt) != timers || fired.Load() != timers {
		t.Fatalf("%d timers fired, %d counted, want %d", len(firedAt), fired.Load(), timers)
	}
	for timer, due := range dueAt {
		if firedAt[timer].Before(due) {
			t.Errorf("timer %d fired %s early", timer, due.Sub(firedAt[timer]))
		}
	}
}

func TestACancelledTimerDoesNotFire(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(engine.StartTimer{TimerID: 1, DurationMS: 0}, engine.StartTimer{TimerID: 2, DurationMS: 0})
	f.signal(id, "paid", "p1")
	f.decide(engine.CancelTimer{TimerID: 1})
	eventually(t, "the other timer", func() bool { return must[int](t)(f.FireTimers(t.Context(), 10)) == 1 })
	events := f.history(id)
	if last := payload[engine.TimerFired](t, events[len(events)-1]); last.TimerID != 2 {
		t.Fatalf("timer %d fired", last.TimerID)
	}
	// A timer that has already fired can still be cancelled by code that has not seen the event.
	f.decide(engine.CancelTimer{TimerID: 2})
	f.decideNothingLeft(id)
}

// decideNothingLeft checks that the run has no pending timers and no workflow task.
func (f *fixture) decideNothingLeft(id uuid.UUID) {
	f.t.Helper()
	if timers := must[[]store.Timer](f.t)(f.PendingTimers(f.t.Context(), id)); len(timers) != 0 {
		f.t.Fatalf("pending timers: %+v", timers)
	}
	if tasks := must[[]store.Task](f.t)(f.OpenTasks(f.t.Context(), id)); len(tasks) != 0 {
		f.t.Fatalf("open tasks: %+v", tasks)
	}
}

func TestClosingARunCancelsItsTimers(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(engine.StartTimer{TimerID: 1, DurationMS: 1}, engine.CompleteRun{})
	time.Sleep(5 * time.Millisecond)
	if n := must[int](t)(f.FireTimers(t.Context(), 10)); n != 0 {
		t.Fatal("a timer of a closed run fired")
	}
	f.wantTypes(id, "RunStarted", "WorkflowTaskCompleted", "TimerStarted", "RunCompleted")
	f.decideNothingLeft(id)
}

// ---- Signals ----

func TestM08_ARepeatedSignalIsRecordedOnce(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	var first atomic.Int64
	inParallel(10, func(int) {
		runID, duplicate, err := f.SignalRun(t.Context(), engine.RunRef{WorkflowID: "order-1"}, "paid", "payment-7", nil)
		if err != nil || runID != id {
			t.Errorf("run %s, %v", runID, err)
		}
		if !duplicate {
			first.Add(1)
		}
	})
	if first.Load() != 1 {
		t.Errorf("%d calls were told that their signal is new", first.Load())
	}
	f.signal(id, "paid", "payment-8")
	f.wantTypes(id, "RunStarted", "SignalReceived", "SignalReceived")
}

func TestM08_SignalsToAClosedRun(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.signal(id, "paid", "payment-7")
	f.decide(engine.CompleteRun{})
	order := engine.RunRef{WorkflowID: "order-1"}

	// The sender did not get the first answer and repeats the signal. It must not think that it was refused.
	if _, duplicate, err := f.SignalRun(t.Context(), order, "paid", "payment-7", nil); err != nil || !duplicate {
		t.Fatalf("duplicate %v, %v", duplicate, err)
	}
	_, _, err := f.SignalRun(t.Context(), order, "paid", "payment-8", nil)
	wantErr(t, err, engine.ErrRunClosed)
	_, _, err = f.SignalRun(t.Context(), engine.RunRef{WorkflowID: "nobody"}, "paid", "payment-8", nil)
	wantErr(t, err, engine.ErrNotFound)

	// The same holds when the workflow id is used again: the old signal does not leak into the new run.
	second := f.start("order-1")
	runID, duplicate, err := f.SignalRun(t.Context(), order, "paid", "payment-7", nil)
	if err != nil || !duplicate || runID != id {
		t.Fatalf("run %s, duplicate %v, %v", runID, duplicate, err)
	}
	if _, duplicate, err = f.SignalRun(t.Context(), order, "paid", "payment-8", nil); err != nil || duplicate {
		t.Fatalf("duplicate %v, %v", duplicate, err)
	}
	f.wantTypes(second, "RunStarted", "SignalReceived")
}

// A signal that was accepted must have been seen by the worker that closed the run. A signal that comes too late must be
// refused, so that its sender can do something else with it.
func TestM08_ASignalIsNeverLostWhileARunCloses(t *testing.T) {
	f := setup(t, engine.Config{})
	const runs = 100
	var accepted, refused, repeated atomic.Int64
	for i := range runs {
		workflowID := fmt.Sprintf("order-%d", i)
		id := f.start(workflowID)
		task := f.leaseWorkflow("w1")
		inParallel(2, func(who int) {
			if who == 0 {
				_, _, err := f.SignalRun(t.Context(), byID(id), "paid", "p", nil)
				switch {
				case err == nil:
					accepted.Add(1)
				case errors.Is(err, engine.ErrRunClosed):
					refused.Add(1)
				default:
					t.Error(err)
				}
				return
			}
			if i%2 == 0 { // sometimes the signal is faster, sometimes the worker
				time.Sleep(rand.N(4 * time.Millisecond))
			}
			for {
				rejected, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{engine.CompleteRun{}})
				if err != nil {
					t.Error(err)
					return
				}
				if !rejected {
					return
				}
				repeated.Add(1)
				task, err = f.LeaseWorkflowTask(t.Context(), queue, "w1")
				if err != nil || task == nil {
					t.Errorf("no workflow task after a refused decision: %v", err)
					return
				}
			}
		})
		events := f.history(id)
		boundary := payload[engine.WorkflowTaskCompleted](t, events[len(events)-2])
		if signals := count(events, engine.TypeSignalReceived); signals == 1 && boundary.LastSeenEventID != 2 {
			t.Errorf("%s: the run closed without having seen its signal: %v", workflowID, types(events))
		}
	}
	t.Logf("%d signals accepted, %d refused, %d decisions repeated", accepted.Load(), refused.Load(), repeated.Load())
	if accepted.Load()+refused.Load() != runs {
		t.Errorf("%d answers for %d signals", accepted.Load()+refused.Load(), runs)
	}
	if accepted.Load() == 0 || refused.Load() == 0 || repeated.Load() == 0 {
		t.Error("the race did not go both ways, so this test proves nothing")
	}
}

// ---- Cancellation ----

func TestM09_CancellingEndsWaitingActivitiesAtOnceAndLetsRunningOnesFinish(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	shielded := engine.ScheduleActivity{ActivityID: 4, ActivityType: "step", Options: options(nil), Shielded: true}
	slowRetry := func(o *engine.ActivityOptions) { o.Retry.InitialIntervalMS, o.Retry.MaxIntervalMS = 60_000, 60_000 }
	f.decide(schedule(1, nil), schedule(2, slowRetry), schedule(3, nil), shielded)
	leased := map[int64]*engine.ActivityTask{}
	for range 3 {
		task := f.leaseActivity("w1")
		leased[*task.Task.ActivityID] = task
	}
	if len(leased) != 3 || leased[1] == nil || leased[2] == nil || leased[3] == nil {
		t.Fatalf("activities were not handed out in order: %v", leased)
	}
	// 1 and 3 are running, 2 waits for its next attempt, 4 waits for a worker.
	must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&leased[2].Task), engine.Failure{Type: "Busy"}, false))
	f.cancel(id)
	f.cancel(id) // a repeated request changes nothing

	events := f.history(id)
	if got := types(events[6:]); !slices.Equal(got, []string{"RunCancelRequested", "ActivityCancelled"}) {
		t.Fatalf("after the request: %v", got)
	}
	cancelled := payload[engine.ActivityCancelled](t, events[7])
	if cancelled.ActivityID != 2 || cancelled.LastFailure == nil || cancelled.LastFailure.Type != "Busy" {
		t.Fatalf("unexpected event: %+v", cancelled)
	}
	if reason := payload[engine.RunCancelRequested](t, events[6]).Reason; reason != "changed my mind" {
		t.Fatalf("reason: %q", reason)
	}

	// The running activities are told to stop. One is already done, the other one listens.
	if h := must[store.Heartbeat](t)(f.Heartbeat(t.Context(), leaseOf(&leased[3].Task), nil)); !h.CancelRequested {
		t.Fatal("the heartbeat does not mention the cancellation")
	}
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&leased[1].Task), json.RawMessage(`"seat-7"`)))
	if must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&leased[3].Task), engine.Failure{Type: "AbortError"}, true)) {
		t.Fatal("an activity that stopped because of the cancellation is retried")
	}
	events = f.history(id)
	if got := types(events[8:]); !slices.Equal(got, []string{"ActivityCompleted", "ActivityCancelled"}) {
		t.Fatalf("after the end of the running activities: %v", got)
	}

	// The shielded activity does not notice any of this.
	last := f.leaseActivity("w1")
	if *last.Task.ActivityID != 4 || last.Task.CancelRequested {
		t.Fatalf("unexpected task: %+v", last.Task)
	}
	f.ok(f.CompleteActivityTask(t.Context(), leaseOf(&last.Task), nil))
	f.decide(engine.ConfirmCancel{})
	run := f.run(id)
	if run.Status != store.StatusCancelled || run.ClosedAt == nil {
		t.Fatalf("the run is %s", run.Status)
	}
	events = f.history(id)
	if end := payload[engine.RunCancelled](t, events[len(events)-1]); end.Reason != "changed my mind" {
		t.Fatalf("reason: %q", end.Reason)
	}
}

func TestM09_ARunningActivityIsNotRepeatedAfterACancellation(t *testing.T) {
	for name, end := range map[string]func(f *fixture, task *engine.ActivityTask){
		"it fails": func(f *fixture, task *engine.ActivityTask) {
			if must[bool](f.t)(f.FailActivityTask(f.t.Context(), leaseOf(&task.Task), engine.Failure{Type: "Busy"}, false)) {
				f.t.Fatal("the activity is retried")
			}
		},
		"its worker dies": func(f *fixture, _ *engine.ActivityTask) {
			f.pass(time.Minute)
			f.reap()
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, engine.Config{})
			id := f.start("order-1")
			f.decide(schedule(1, nil))
			task := f.leaseActivity("w1")
			f.cancel(id)
			end(f, task)
			events := f.wantTypes(id, "RunStarted", "WorkflowTaskCompleted", "ActivityScheduled", "RunCancelRequested", "ActivityCancelled")
			// The workflow learns why, because a timeout can mean that the activity had an effect.
			if last := payload[engine.ActivityCancelled](t, events[4]).LastFailure; last == nil || last.Type == "" {
				t.Fatalf("last failure: %+v", last)
			}
		})
	}
}

func TestM09_AFinalFailureStaysAFailure(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.Retry.NonRetryableTypes = []string{"SeatTaken"} }))
	task := f.leaseActivity("w1")
	f.cancel(id)
	must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&task.Task), engine.Failure{Type: "SeatTaken"}, false))
	f.wantTypes(id, "RunStarted", "WorkflowTaskCompleted", "ActivityScheduled", "RunCancelRequested", "ActivityFailed")
}

func TestM09_ActivitiesThatAWorkerSchedulesWithoutKnowingAboutTheCancellationDoNotStart(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	task := f.leaseWorkflow("w1")
	f.cancel(id)
	shielded := engine.ScheduleActivity{ActivityID: 2, ActivityType: "step", Options: options(nil), Shielded: true}
	must[bool](t)(f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{schedule(1, nil), shielded}))
	f.wantTypes(id, "RunStarted", "RunCancelRequested", "WorkflowTaskCompleted", "ActivityScheduled", "ActivityCancelled", "ActivityScheduled")
	if next := f.leaseActivity("w1"); *next.Task.ActivityID != 2 {
		t.Fatalf("activity %d started", *next.Task.ActivityID)
	}
	if next := f.leaseWorkflow("w1"); next.LastEventID != 6 {
		t.Fatalf("the next round sees %d events", next.LastEventID)
	}
}

func TestM09_WhatCannotBeCancelled(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	task := f.leaseWorkflow("w1")
	_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{engine.ConfirmCancel{}})
	var invalid *engine.InvalidError
	if !errors.As(err, &invalid) {
		t.Fatalf("a run ended as cancelled although nobody asked: %v", err)
	}
	must[bool](t)(f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, []engine.Command{engine.CompleteRun{}}))
	_, err = f.CancelRun(t.Context(), byID(id), "")
	wantErr(t, err, engine.ErrRunClosed)

	// A repeated request succeeds, even though the run has closed in the meantime.
	second := f.start("order-2")
	f.cancel(second)
	f.decide(engine.ConfirmCancel{})
	f.cancel(second)
}

func TestTimerCommandsAreChecked(t *testing.T) {
	f := setup(t, engine.Config{})
	f.start("order-1")
	task := f.leaseWorkflow("w1")
	for name, cmds := range map[string][]engine.Command{
		"a gap in the numbers":    {engine.StartTimer{TimerID: 2}},
		"a negative duration":     {engine.StartTimer{TimerID: 1, DurationMS: -1}},
		"cancelling the unknown":  {engine.CancelTimer{TimerID: 1}},
		"cancelling before start": {engine.CancelTimer{TimerID: 1}, engine.StartTimer{TimerID: 1}},
	} {
		_, err := f.CompleteWorkflowTask(t.Context(), leaseOf(&task.Task), task.LastEventID, cmds)
		var invalid *engine.InvalidError
		if !errors.As(err, &invalid) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
