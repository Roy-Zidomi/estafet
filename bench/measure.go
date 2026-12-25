//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/metadata"

	"github.com/Roy-Zidomi/estafet/internal/lab"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
)

// Load says how much there is to do. Exactly one field is set.
type Load struct {
	// New workflows per second, at random moments, no matter how long the others take. This is how customers behave, and
	// the way to measure latency: a system that is slow does not get less to do.
	Rate int `json:"rate,omitempty"`
	// Workflows that are open at any time. When one ends, the next one starts. This shows how much the system can do.
	Open int `json:"open,omitempty"`
}

func (l Load) String() string {
	if l.Rate > 0 {
		return fmt.Sprintf("%d new per s", l.Rate)
	}
	return fmt.Sprintf("%d open", l.Open)
}

// Measurement is what one load has shown. Latencies are in milliseconds, from the moment at which the client wanted to
// start the workflow until it had the result.
type Measurement struct {
	Load Load `json:"load"`
	// How long a single small commit took just before, in milliseconds. This is the speed of the disk, and it varies.
	Commit    float64 `json:"commit"`
	Finished  int     `json:"finished"`
	PerSecond float64 `json:"perSecond"`
	P50       float64 `json:"p50"`
	P95       float64 `json:"p95"`
	P99       float64 `json:"p99"`
	// Transactions of the database per second.
	Commits float64 `json:"commits"`
	Cores   Cores   `json:"cores"`
	// The average number of database sessions that were working or waiting, by reason.
	Sessions   map[string]float64 `json:"sessions"`
	Statements []Statement        `json:"statements,omitempty"`
}

// Statement is what the database has executed, per finished workflow.
type Statement struct {
	Text         string  `json:"text"`
	Calls        float64 `json:"calls"`
	Milliseconds float64 `json:"milliseconds"`
}

// Cores is how much of the processor each part has used.
type Cores struct {
	Database float64 `json:"database"`
	Servers  float64 `json:"servers"`
	Workers  float64 `json:"workers"`
	Client   float64 `json:"client"`
}

func (m Measurement) String() string {
	return fmt.Sprintf("%s: %.1f finished per s, p50 %.0f ms, p95 %.0f ms, p99 %.0f ms, one commit %.1f ms (%s)",
		m.Load, m.PerSecond, m.P50, m.P95, m.P99, m.Commit, m.sessions())
}

func (m Measurement) sessions() string {
	names := slices.SortedFunc(maps.Keys(m.Sessions), func(a, b string) int {
		return int(math.Copysign(1, m.Sessions[b]-m.Sessions[a]))
	})
	var parts []string
	for _, name := range names[:min(4, len(names))] {
		parts = append(parts, fmt.Sprintf("%s %.1f", name, m.Sessions[name]))
	}
	return strings.Join(parts, ", ")
}

// sample is one workflow as its client has seen it.
type sample struct{ wanted, finished time.Time }

// Measure puts a load on the system. Only what happens after the warm-up counts.
func (w *World) Measure(ctx context.Context, load Load, warmup, duration time.Duration) (Measurement, error) {
	ctx, cancel := context.WithTimeout(ctx, warmup+duration+2*time.Minute)
	defer cancel()
	commit, err := w.commitTime(ctx)
	if err != nil {
		return Measurement{}, err
	}
	from := time.Now().Add(warmup)
	to := from.Add(duration)

	var mu sync.Mutex
	var samples []sample
	var failed error
	var clients sync.WaitGroup
	one := func(wanted time.Time) {
		err := w.runWorkflow(ctx)
		mu.Lock()
		defer mu.Unlock()
		samples = append(samples, sample{wanted, time.Now()})
		failed = errors.Join(failed, err)
	}
	if load.Open > 0 {
		for range load.Open {
			clients.Go(func() {
				for now := time.Now(); now.Before(to) && ctx.Err() == nil; now = time.Now() {
					one(now)
				}
			})
		}
	} else {
		clients.Go(func() {
			gaps := rand.New(rand.NewPCG(1, uint64(load.Rate))) //nolint:gosec // the same moments in every measurement
			for next := time.Now(); next.Before(to); {
				time.Sleep(time.Until(next))
				wanted := next
				clients.Go(func() { one(wanted) })
				next = next.Add(time.Duration(gaps.ExpFloat64() / float64(load.Rate) * float64(time.Second)))
			}
		})
	}

	time.Sleep(time.Until(from))
	if w.size.Statements {
		if _, err := w.db.Exec(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
			return Measurement{}, err
		}
	}
	before, err := w.usage(ctx)
	if err != nil {
		return Measurement{}, err
	}
	sessions, err := w.watchSessions(ctx, to)
	if err != nil {
		return Measurement{}, err
	}
	after, err := w.usage(ctx)
	if err != nil {
		return Measurement{}, err
	}
	statements, err := w.statements(ctx)
	if err != nil {
		return Measurement{}, err
	}
	clients.Wait()
	if failed != nil {
		return Measurement{}, failed
	}

	m := after.since(before)
	m.Load, m.Commit, m.Sessions, m.Statements = load, commit, sessions, statements
	var latencies []float64
	for _, s := range samples {
		if !s.finished.Before(from) && s.finished.Before(to) {
			m.Finished++
		}
		// With a fixed rate, all workflows of the period count, also those that end later. Otherwise the slowest ones
		// would be missing.
		moment := s.finished
		if load.Rate > 0 {
			moment = s.wanted
		}
		if !moment.Before(from) && moment.Before(to) {
			latencies = append(latencies, float64(s.finished.Sub(s.wanted).Microseconds())/1000)
		}
	}
	for i := range m.Statements {
		m.Statements[i].Calls /= float64(m.Finished)
		m.Statements[i].Milliseconds /= float64(m.Finished)
	}
	m.PerSecond = float64(m.Finished) / duration.Seconds()
	slices.Sort(latencies)
	m.P50, m.P95, m.P99 = percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99)
	return m, nil
}

// commitTime is the median duration of a commit while nothing else happens.
func (w *World) commitTime(ctx context.Context) (float64, error) {
	if _, err := w.db.Exec(ctx, "CREATE TABLE IF NOT EXISTS disk_speed (n int)"); err != nil {
		return 0, err
	}
	times := make([]float64, 100)
	for i := range times {
		start := time.Now()
		if _, err := w.db.Exec(ctx, "INSERT INTO disk_speed VALUES (1)"); err != nil {
			return 0, err
		}
		times[i] = float64(time.Since(start).Microseconds()) / 1000
	}
	return median(times), nil
}

// percentile returns the smallest value that is not exceeded by p percent of all values. The values must be sorted.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	return sorted[max(0, int(math.Ceil(p/100*float64(len(sorted))))-1)]
}

// runWorkflow starts a workflow and waits for its result.
func (w *World) runWorkflow(ctx context.Context) error {
	n := w.next.Add(1)
	client := w.clients[n%uint64(len(w.clients))]
	id := fmt.Sprintf("bench-%d", n)
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+apiKey)
	started, err := client.StartRun(ctx, &pb.StartRunRequest{
		WorkflowId: id, WorkflowType: "fiveSteps", TaskQueue: "bench", Input: []byte("1"), RequestId: id,
	})
	if err != nil {
		return fmt.Errorf("start: %w", err)
	}
	for {
		answer, err := client.WaitRun(ctx, &pb.WaitRunRequest{Run: &pb.RunRef{RunId: started.RunId}})
		if err != nil {
			return fmt.Errorf("wait: %w", err)
		}
		switch answer.Status {
		case pb.RunStatus_RUN_STATUS_RUNNING:
		case pb.RunStatus_RUN_STATUS_COMPLETED:
			if string(answer.Result) != "6" {
				return fmt.Errorf("the result of %s is %s and not 6", id, answer.Result)
			}
			return nil
		default:
			return fmt.Errorf("%s ended as %s", id, answer.Status)
		}
	}
}

// usage is how much has been used and done up to a moment.
type usage struct {
	at                                  time.Time
	database, servers, workers, clients time.Duration
	commits                             int64
}

func (w *World) usage(ctx context.Context) (usage, error) {
	var u usage
	var err error
	if u.database, err = w.postgres.CPU(ctx); err != nil {
		return u, err
	}
	for _, group := range []struct {
		processes []*lab.Process
		total     *time.Duration
	}{{w.servers, &u.servers}, {w.workers, &u.workers}} {
		for _, p := range group.processes {
			cpu, err := p.CPU()
			if err != nil {
				return u, err
			}
			*group.total += cpu
		}
	}
	var self syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &self); err != nil {
		return u, err
	}
	u.clients = time.Duration(self.Utime.Nano() + self.Stime.Nano())
	u.at = time.Now()
	return u, w.db.QueryRow(ctx, "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()").Scan(&u.commits)
}

func (u usage) since(before usage) Measurement {
	seconds := u.at.Sub(before.at).Seconds()
	cores := func(now, then time.Duration) float64 { return (now - then).Seconds() / seconds }
	return Measurement{
		Commits: float64(u.commits-before.commits) / seconds,
		Cores: Cores{
			Database: cores(u.database, before.database), Servers: cores(u.servers, before.servers),
			Workers: cores(u.workers, before.workers), Client: cores(u.clients, before.clients),
		},
	}
}

// statements lists what the database has executed since the last reset, the most expensive first.
func (w *World) statements(ctx context.Context) ([]Statement, error) {
	if !w.size.Statements {
		return nil, nil
	}
	rows, _ := w.db.Query(ctx, `
		SELECT left(regexp_replace(query, '\s+', ' ', 'g'), 110), calls::float8, total_exec_time
		FROM pg_stat_statements JOIN pg_database d ON d.oid = dbid
		WHERE d.datname = current_database() AND query NOT LIKE '%pg_stat_%'
		ORDER BY total_exec_time DESC LIMIT 25`)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Statement])
}

// watchSessions looks at the database again and again until the given moment, and counts what its sessions are busy with.
func (w *World) watchSessions(ctx context.Context, until time.Time) (map[string]float64, error) {
	total := map[string]float64{}
	looks := 0
	for ; time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		rows, err := w.db.Query(ctx, `
			SELECT coalesce(wait_event_type || ' ' || wait_event, 'CPU'), count(*)
			FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()
			GROUP BY 1`)
		if err != nil {
			return nil, err
		}
		var name string
		var n float64
		for rows.Next() {
			if err := rows.Scan(&name, &n); err != nil {
				return nil, err
			}
			total[name] += n
		}
		if rows.Err() != nil {
			return nil, rows.Err()
		}
		looks++
	}
	for name := range total {
		total[name] /= float64(looks)
	}
	return total, nil
}
