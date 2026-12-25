package metrics_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Roy-Zidomi/estafet/server/engine"
	"github.com/Roy-Zidomi/estafet/server/internal/testdb"
	"github.com/Roy-Zidomi/estafet/server/metrics"
	"github.com/Roy-Zidomi/estafet/server/store"
)

func TestQueuesRetriesAndLatenciesAreReported(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	registry := prometheus.NewRegistry()
	m := metrics.New(registry)
	s := testdb.New(t)
	metrics.RegisterStore(registry, s)
	e := engine.New(s, engine.Config{Metrics: m})
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	lease := func(task store.Task) engine.Lease {
		return engine.Lease{RunID: task.RunID, TaskID: task.ID, Token: *task.LeaseToken}
	}

	_, _, err := e.StartRun(ctx, engine.StartRequest{WorkflowID: "a", WorkflowType: "order", TaskQueue: "q"})
	check(err)
	decision, err := e.LeaseWorkflowTask(ctx, "q", "w")
	check(err)
	options := engine.ActivityOptions{StartToCloseMS: 1000, Retry: engine.RetryPolicy{InitialIntervalMS: 60_000, MaxAttempts: 2}}
	_, err = e.CompleteWorkflowTask(ctx, lease(decision.Task), 1, []engine.Command{
		engine.ScheduleActivity{ActivityID: 1, ActivityType: "pay", Options: options},
		engine.ScheduleActivity{ActivityID: 2, ActivityType: "ship", Options: options},
		engine.ScheduleActivity{ActivityID: 3, ActivityType: "ship", Options: options},
	})
	check(err)
	first, err := e.LeaseActivityTask(ctx, "q", "w")
	check(err)
	_, err = e.FailActivityTask(ctx, lease(first.Task), engine.Failure{Type: "Busy"}, false)
	check(err)
	second, err := e.LeaseActivityTask(ctx, "q", "w")
	check(err)
	check(e.CompleteActivityTask(ctx, lease(second.Task), json.RawMessage(`1`)))
	if err := e.CompleteActivityTask(ctx, lease(first.Task), nil); err == nil {
		t.Fatal("a late report was accepted")
	}

	// One activity waits for a retry, one for a worker, and the run waits for its next decision.
	check(testutil.GatherAndCompare(registry, strings.NewReader(`
		# HELP estafet_activity_retries_total Failed attempts that are followed by another attempt.
		# TYPE estafet_activity_retries_total counter
		estafet_activity_retries_total{activity_type="pay"} 1
		# HELP estafet_late_reports_total Reports that were rejected because the worker had lost its lease.
		# TYPE estafet_late_reports_total counter
		estafet_late_reports_total{kind="activity"} 1
		# HELP estafet_runs_started_total Runs that were created.
		# TYPE estafet_runs_started_total counter
		estafet_runs_started_total{workflow_type="order"} 1
		# HELP estafet_tasks Open tasks. The state is ready (waiting for a worker), delayed (waiting for the next attempt) or leased.
		# TYPE estafet_tasks gauge
		estafet_tasks{kind="activity",queue="q",state="delayed"} 1
		estafet_tasks{kind="activity",queue="q",state="leased"} 0
		estafet_tasks{kind="activity",queue="q",state="ready"} 1
		estafet_tasks{kind="workflow",queue="q",state="delayed"} 0
		estafet_tasks{kind="workflow",queue="q",state="leased"} 0
		estafet_tasks{kind="workflow",queue="q",state="ready"} 1
	`), "estafet_activity_retries_total", "estafet_late_reports_total", "estafet_runs_started_total", "estafet_tasks"))
	for name, want := range map[string]int{
		"estafet_queue_wait_seconds":       2, // workflow and activity
		"estafet_activity_attempt_seconds": 2, // pay failed, ship completed
		"estafet_queue_oldest_seconds":     2,
	} {
		if got, err := testutil.GatherAndCount(registry, name); err != nil || got != want {
			t.Errorf("%s has %d series, want %d (%v)", name, got, want, err)
		}
	}
}
