package engine_test

import (
	"encoding/json"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func TestM05_DelaysGrowExponentiallyUpToAMaximum(t *testing.T) {
	policy := engine.RetryPolicy{InitialIntervalMS: 100, BackoffCoefficient: 2, MaxIntervalMS: 1000}
	for _, c := range []struct {
		attempt   int32
		longestMS float64
	}{{1, 100}, {2, 200}, {3, 400}, {4, 800}, {5, 1000}, {6, 1000}, {5000, 1000}} {
		// The jitter takes away up to one half.
		for _, random := range []float64{0, 0.25, 0.5, 0.999} {
			delay, retry := policy.Next(c.attempt, engine.Failure{Type: "Error"}, random)
			want := c.longestMS * (0.5 + random/2)
			if got := float64(delay) / float64(time.Millisecond); !retry || math.Abs(got-want) > 0.001 {
				t.Errorf("attempt %d, random %v: got %v ms (retry %v), want %v ms", c.attempt, random, got, retry, want)
			}
		}
	}
}

func TestM05_WhenRetriesStop(t *testing.T) {
	limited := engine.RetryPolicy{InitialIntervalMS: 1, BackoffCoefficient: 1, MaxIntervalMS: 1, MaxAttempts: 3}
	picky := engine.RetryPolicy{InitialIntervalMS: 1, BackoffCoefficient: 1, MaxIntervalMS: 1, NonRetryableTypes: []string{"SeatTaken"}}
	for _, c := range []struct {
		name    string
		policy  engine.RetryPolicy
		attempt int32
		failure engine.Failure
		retry   bool
	}{
		{"second of three", limited, 2, engine.Failure{Type: "Error"}, true},
		{"third of three", limited, 3, engine.Failure{Type: "Error"}, false},
		{"no limit", picky, 1_000_000, engine.Failure{Type: "Error"}, true},
		{"listed type", picky, 1, engine.Failure{Type: "SeatTaken"}, false},
		{"marked by the activity", picky, 1, engine.Failure{Type: "Error", NonRetryable: true}, false},
	} {
		if _, retry := c.policy.Next(c.attempt, c.failure, 0.5); retry != c.retry {
			t.Errorf("%s: retry is %v, want %v", c.name, retry, c.retry)
		}
	}
}

// nextAttempt waits until the activity is available again.
func (f *fixture) nextAttempt(worker string) *engine.ActivityTask {
	f.t.Helper()
	var task *engine.ActivityTask
	eventually(f.t, "the next attempt", func() bool {
		task = must[*engine.ActivityTask](f.t)(f.LeaseActivityTask(f.t.Context(), queue, worker))
		return task != nil
	})
	return task
}

func TestM05_AnActivityFailsForGoodAfterItsLastAttempt(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.Retry.MaxAttempts = 3 }))
	for attempt := int32(1); attempt <= 3; attempt++ {
		task := f.nextAttempt("w1")
		if task.Task.Attempt != attempt {
			t.Fatalf("attempt %d, want %d", task.Task.Attempt, attempt)
		}
		if n := len(f.history(id)); n != 3 {
			t.Fatalf("attempts that are repeated must not fill the history, found %d events", n)
		}
		willRetry := must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&task.Task), engine.Failure{Type: "Busy", Message: "try later"}, false))
		if willRetry != (attempt < 3) {
			t.Fatalf("attempt %d: will retry is %v", attempt, willRetry)
		}
	}
	events := f.history(id)
	failed := payload[engine.ActivityFailed](t, events[3])
	if len(events) != 4 || failed.Attempt != 3 || failed.Failure.Type != "Busy" || failed.Failure.Message != "try later" {
		t.Fatalf("unexpected end: %v, %+v", types(events), failed)
	}
	f.leaseWorkflow("w1") // the workflow is told about it
}

func TestM05_ARetryIsNotAvailableBeforeItsDelayHasPassed(t *testing.T) {
	f := setup(t, engine.Config{})
	f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.Retry.InitialIntervalMS, o.Retry.MaxIntervalMS = 600_000, 600_000 }))
	first := f.leaseActivity("w1")
	must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&first.Task), engine.Failure{Type: "Busy"}, false))
	// The jitter allows 5 to 10 minutes.
	f.pass(299 * time.Second)
	if early := must[*engine.ActivityTask](t)(f.LeaseActivityTask(t.Context(), queue, "w1")); early != nil {
		t.Fatal("the next attempt started too early")
	}
	f.pass(301 * time.Second)
	if second := f.leaseActivity("w1"); second.Task.Attempt != 2 {
		t.Fatalf("attempt %d, want 2", second.Task.Attempt)
	}
}

func TestM05_ListedErrorTypesAreNotRetried(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.Retry.NonRetryableTypes = []string{"SeatTaken"} }))
	task := f.leaseActivity("w1")
	if must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&task.Task), engine.Failure{Type: "SeatTaken"}, false)) {
		t.Fatal("the activity is retried")
	}
	if n := count(f.history(id), engine.TypeActivityFailed); n != 1 {
		t.Fatalf("%d failures recorded, want 1", n)
	}
}

// reap runs the background scan until it has handled a task.
func (f *fixture) reap() {
	f.t.Helper()
	eventually(f.t, "an expired lease", func() bool { return must[int](f.t)(f.ReapExpiredLeases(f.t.Context(), 10)) == 1 })
}

func (f *fixture) lastFailure(id uuid.UUID) engine.Failure {
	f.t.Helper()
	tasks := must[[]store.Task](f.t)(f.store.OpenTasks(f.t.Context(), id))
	if len(tasks) != 1 {
		f.t.Fatalf("%d open tasks, want 1", len(tasks))
	}
	var failure engine.Failure
	f.ok(json.Unmarshal(tasks[0].LastFailure, &failure))
	return failure
}

func (f *fixture) wantNothingExpired() {
	f.t.Helper()
	if n := must[int](f.t)(f.ReapExpiredLeases(f.t.Context(), 10)); n != 0 {
		f.t.Fatal("a living activity was taken away from its worker")
	}
}

func TestM06_StartToCloseTimeout(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.StartToCloseMS, o.Retry.MaxAttempts = 60_000, 2 }))

	f.leaseActivity("silent")
	f.pass(50 * time.Second)
	f.wantNothingExpired()
	f.pass(10 * time.Second)
	f.reap()
	if failure := f.lastFailure(id); failure.Type != engine.FailureTimeout || failure.Timeout != engine.TimeoutStartToClose {
		t.Fatalf("unexpected failure: %+v", failure)
	}
	if second := f.nextAttempt("silent"); second.Task.Attempt != 2 {
		t.Fatalf("attempt %d, want 2", second.Task.Attempt)
	}
	f.wantNothingExpired() // the second attempt has its own 60 seconds
	f.pass(60 * time.Second)
	f.reap()
	failed := payload[engine.ActivityFailed](t, f.history(id)[3])
	if failed.Attempt != 2 || failed.Failure.Timeout != engine.TimeoutStartToClose || failed.WorkerID != "silent" {
		t.Fatalf("unexpected end: %+v", failed)
	}
}

func TestM06_TheServerNoticesATimeoutOnItsOwn(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.StartToCloseMS = 50 }))
	f.leaseActivity("silent")
	f.reap() // this time the clock is real
	if failure := f.lastFailure(id); failure.Timeout != engine.TimeoutStartToClose {
		t.Fatalf("unexpected failure: %+v", failure)
	}
}

func TestM06_HeartbeatsKeepAnActivityAliveAndSilenceEndsIt(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.StartToCloseMS, o.HeartbeatMS = 3_600_000, 60_000 }))
	task := f.leaseActivity("w1")
	lease := leaseOf(&task.Task)

	// Work for much longer than the heartbeat timeout.
	for range 5 {
		f.pass(40 * time.Second)
		f.wantNothingExpired()
		h := must[store.Heartbeat](t)(f.Heartbeat(t.Context(), lease, json.RawMessage(`{"page":7}`)))
		if h.CancelRequested || h.Lease <= 50*time.Second || h.Lease > 60*time.Second {
			t.Fatalf("unexpected answer: %+v", h)
		}
	}
	must[store.Heartbeat](t)(f.Heartbeat(t.Context(), lease, nil)) // keeps the details

	// Now the worker is silent.
	f.pass(60 * time.Second)
	f.reap()
	if failure := f.lastFailure(id); failure.Timeout != engine.TimeoutHeartbeat {
		t.Fatalf("unexpected failure: %+v", failure)
	}
	_, err := f.Heartbeat(t.Context(), lease, nil)
	wantErr(t, err, engine.ErrLeaseLost)
	if next := f.nextAttempt("w2"); string(next.Task.HeartbeatDetails) != `{"page":7}` {
		t.Fatalf("the next attempt got the details %s", next.Task.HeartbeatDetails)
	}
}

func TestM06_HeartbeatsDoNotExtendTheStartToCloseTimeout(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	f.decide(schedule(1, func(o *engine.ActivityOptions) { o.StartToCloseMS, o.HeartbeatMS = 100_000, 60_000 }))
	task := f.leaseActivity("w1")
	f.pass(50 * time.Second)
	must[store.Heartbeat](t)(f.Heartbeat(t.Context(), leaseOf(&task.Task), nil))
	f.pass(40 * time.Second)
	if h := must[store.Heartbeat](t)(f.Heartbeat(t.Context(), leaseOf(&task.Task), nil)); h.Lease > 10*time.Second {
		t.Fatalf("90 of 100 seconds are over, but the lease lasts another %s", h.Lease)
	}
	f.pass(10 * time.Second)
	// Nobody has taken the task away yet. The heartbeat comes too late all the same.
	_, err := f.Heartbeat(t.Context(), leaseOf(&task.Task), nil)
	wantErr(t, err, engine.ErrLeaseLost)
	f.reap()
	if failure := f.lastFailure(id); failure.Timeout != engine.TimeoutStartToClose {
		t.Fatalf("unexpected failure: %+v", failure)
	}
}

func TestM06_ScheduleToStartTimeout(t *testing.T) {
	f := setup(t, engine.Config{})
	id := f.start("order-1")
	limited := func(o *engine.ActivityOptions) { o.StartToCloseMS, o.ScheduleToStartMS = 3_600_000, 60_000 }
	f.decide(schedule(1, limited), schedule(2, limited))
	missed := func() int { return must[int](t)(f.FailMissedStarts(t.Context(), 10)) }

	f.pass(50 * time.Second)
	started := f.leaseActivity("w1") // in time
	if n := missed(); n != 0 {
		t.Fatalf("%d activities ended before their timeout", n)
	}
	f.pass(10 * time.Second)
	if n := missed(); n != 1 {
		t.Fatalf("%d activities timed out, want 1: the other one has started", n)
	}
	events := f.history(id)
	failed := payload[engine.ActivityFailed](t, events[4])
	if len(events) != 5 || failed.ActivityID == *started.Task.ActivityID || failed.Attempt != 0 || failed.Failure.Timeout != engine.TimeoutScheduleToStart {
		t.Fatalf("unexpected end: %v, %+v", types(events), failed)
	}

	// The clock starts again when the activity is queued for another attempt.
	must[bool](t)(f.FailActivityTask(t.Context(), leaseOf(&started.Task), engine.Failure{Type: "Busy"}, false))
	f.pass(50 * time.Second)
	if n := missed(); n != 0 {
		t.Fatal("the time in the queue of the first attempt was counted again")
	}
	f.pass(10 * time.Second)
	if n := missed(); n != 1 {
		t.Fatalf("%d activities timed out, want 1", n)
	}
	if failed := payload[engine.ActivityFailed](t, f.history(id)[5]); failed.ActivityID != *started.Task.ActivityID || failed.Attempt != 1 {
		t.Fatalf("unexpected end: %+v", failed)
	}
}

func TestM06_ServersThatScanAtTheSameTimeCountATimeoutOnce(t *testing.T) {
	f := setup(t, engine.Config{})
	const activities = 40
	id := f.start("fan-out")
	var cmds []engine.Command
	for i := int64(1); i <= activities; i++ {
		cmds = append(cmds, schedule(i, nil))
	}
	f.decide(cmds...)
	for range activities {
		f.leaseActivity("silent")
	}
	f.pass(time.Minute)

	handled := make([]int, 3)
	inParallel(len(handled), func(server int) {
		n, err := f.ReapExpiredLeases(t.Context(), 100)
		if err != nil {
			t.Error(err)
		}
		handled[server] = n
	})
	if total := handled[0] + handled[1] + handled[2]; total != activities {
		t.Errorf("three servers handled %v, together %d, want %d", handled, total, activities)
	}
	for _, task := range must[[]store.Task](t)(f.store.OpenTasks(t.Context(), id)) {
		if task.Attempt != 2 || task.LeaseToken != nil {
			t.Errorf("activity %d: attempt %d, leased %v", *task.ActivityID, task.Attempt, task.LeaseToken != nil)
		}
	}
}

func TestM06_AStartInTheLastMomentWinsOrLosesButNeverBoth(t *testing.T) {
	f := setup(t, engine.Config{})
	const activities = 120
	id := f.start("fan-out")
	var cmds []engine.Command
	for i := int64(1); i <= activities; i++ {
		cmds = append(cmds, schedule(i, func(o *engine.ActivityOptions) { o.ScheduleToStartMS = 60_000 }))
	}
	f.decide(cmds...)
	f.pass(time.Minute)

	// Every deadline has passed. Workers ask for the activities while the servers are ending them.
	var started, completed atomic.Int32
	inParallel(6, func(i int) {
		if i < 2 {
			if _, err := f.FailMissedStarts(t.Context(), activities); err != nil {
				t.Error(err)
			}
			return
		}
		for {
			task, err := f.LeaseActivityTask(t.Context(), queue, "w")
			if err != nil {
				t.Error(err)
			}
			if task == nil {
				return
			}
			started.Add(1)
			if err := f.CompleteActivityTask(t.Context(), leaseOf(&task.Task), nil); err != nil {
				t.Errorf("activity %d had started, but its result was rejected: %v", *task.Task.ActivityID, err)
				continue
			}
			completed.Add(1)
		}
	})
	events := f.history(id)
	failed := count(events, engine.TypeActivityFailed)
	if got := count(events, engine.TypeActivityCompleted); got != int(completed.Load()) || got+failed != activities {
		t.Errorf("%d results and %d timeouts recorded for %d activities", got, failed, activities)
	}
	if started.Load() == 0 || failed == 0 {
		t.Errorf("no race took place: %d started, %d timed out", started.Load(), failed)
	}
}
