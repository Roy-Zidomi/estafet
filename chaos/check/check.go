// Package check looks for broken promises after a chaos run. It reads the database and the logs of the services. It shares
// no code with the server, so that a mistake in the server cannot hide itself here.
package check

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

//go:embed recorder.sql
var recorder string

// InstallRecorder adds the flight recorder to a database that already has the schema of Estafet.
func InstallRecorder(ctx context.Context, db *pgx.Conn) error {
	_, err := db.Exec(ctx, recorder)
	return err
}

// Names of the files with the evidence.
const (
	OrdersFile  = "orders.jsonl"    // one AcceptedOrder per line, written by the harness
	CallsFile   = "panggilan.jsonl" // every call that reached the services
	EffectsFile = "efek.jsonl"      // everything that the services did
)

// AcceptedOrder is an order that the shop has confirmed.
type AcceptedOrder struct {
	Number string `json:"number"`
}

// Record is one line in the logs of the services.
type Record struct {
	Operation string `json:"operasi"`
	Key       string `json:"kunci"`
	Body      struct {
		Order   string `json:"pesanan"`
		Payment string `json:"pembayaran"`
	} `json:"isi"`
	Answer struct {
		ID     string `json:"id"`
		Number string `json:"nomor"`
	} `json:"jawaban"`
}

// Operations of the services.
const (
	opLock     = "kursi/kunci"
	opRelease  = "kursi/lepas"
	opBill     = "pembayaran/tagihan"
	opPay      = "pembayaran/bayar"
	opRefund   = "pembayaran/refund"
	opIssue    = "tiket/terbitkan"
	opWhatsApp = "whatsapp/kirim"
	opSMS      = "sms/kirim"
)

// Violation is a promise that was not kept.
type Violation struct {
	Rule   string `json:"rule"`
	Detail string `json:"detail"`
}

// Report is the result of a check.
type Report struct {
	Runs           map[string]int64 `json:"runs"` // by workflow type and status
	Events         int64            `json:"events"`
	Activities     int64            `json:"activities"`
	Timers         int64            `json:"timers"`
	Leases         int64            `json:"leases"`
	TakenBack      int64            `json:"takenBack"` // leases that ended without a report from their worker
	Calls          int              `json:"calls"`
	RepeatedCalls  int              `json:"repeatedCalls"` // calls with a key that was used before
	Effects        int              `json:"effects"`
	Payments       int              `json:"payments"`
	Tickets        int              `json:"tickets"`
	Refunds        int              `json:"refunds"`
	MaxTimerLagMS  float64          `json:"maxTimerLagMs"`
	Rules          int              `json:"rules"`
	Violations     []Violation      `json:"violations"`
	ViolationCount int              `json:"violationCount"`
}

const maxShown = 10 // per rule

func (r *Report) rule(name string, details []string) {
	r.Rules++
	r.ViolationCount += len(details)
	for i, detail := range details {
		if i == maxShown {
			detail = fmt.Sprintf("... and %d more", len(details)-maxShown)
		}
		r.Violations = append(r.Violations, Violation{Rule: name, Detail: detail})
		if i == maxShown {
			return
		}
	}
}

// Run checks everything. The run must be over: nothing may change the database or the logs any more.
func Run(ctx context.Context, db *pgx.Conn, dir string) (*Report, error) {
	orders, err := read[AcceptedOrder](filepath.Join(dir, OrdersFile))
	if err != nil {
		return nil, err
	}
	calls, err := read[Record](filepath.Join(dir, CallsFile))
	if err != nil {
		return nil, err
	}
	effects, err := read[Record](filepath.Join(dir, EffectsFile))
	if err != nil {
		return nil, err
	}
	if len(orders) == 0 || len(effects) == 0 {
		return nil, errors.New("there is nothing to check: no orders or no effects were recorded")
	}
	r := &Report{Runs: map[string]int64{}}
	if err := r.checkDatabase(ctx, db, orders); err != nil {
		return nil, err
	}
	r.checkServices(calls, effects)
	if err := r.compare(ctx, db, effects); err != nil {
		return nil, err
	}
	return r, nil
}

func read[T any](path string) ([]T, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var all []T
	lines := bufio.NewScanner(bytes.NewReader(data))
	lines.Buffer(nil, 1<<21)
	for n := 1; lines.Scan(); n++ {
		var one T
		if err := json.Unmarshal(lines.Bytes(), &one); err != nil {
			return nil, fmt.Errorf("%s, line %d: %w", path, n, err)
		}
		all = append(all, one)
	}
	return all, lines.Err()
}

// databaseRules return one row of text for every violation.
var databaseRules = []struct{ name, query string }{
	{"every run ends", `
		SELECT workflow_id || ' is still running after event ' || next_event_id - 1 FROM runs WHERE status = 'running'`},
	{"J-2 event numbers are 1, 2, 3, ... without gaps", `
		SELECT r.workflow_id || ': next number is ' || r.next_event_id || ', but there are ' || coalesce(e.n, 0) ||
			' events from ' || coalesce(e.first, 0) || ' to ' || coalesce(e.last, 0)
		FROM runs r LEFT JOIN (
			SELECT run_id, count(*) AS n, min(event_id) AS first, max(event_id) AS last FROM history_events GROUP BY run_id
		) e ON e.run_id = r.id
		WHERE (e.n, e.first, e.last) IS DISTINCT FROM (r.next_event_id - 1, 1::bigint, r.next_event_id - 1)`},
	{"J-2 a history starts once and ends once, and the end matches the status", `
		SELECT r.workflow_id || ' is ' || r.status || ', but its history is ' || coalesce(e.first, '?') || ' ... ' || coalesce(e.ends, 'open')
		FROM runs r LEFT JOIN (
			SELECT run_id,
				string_agg(type, ' ') FILTER (WHERE event_id = 1) AS first,
				count(*) FILTER (WHERE type = 'RunStarted') AS starts,
				string_agg(type || '@' || event_id, ' ') FILTER (WHERE type IN ('RunCompleted', 'RunFailed', 'RunCancelled')) AS ends
			FROM history_events GROUP BY run_id
		) e ON e.run_id = r.id
		WHERE r.status <> 'running' AND (e.first, e.starts, e.ends) IS DISTINCT FROM
			('RunStarted', 1::bigint, 'Run' || initcap(r.status) || '@' || r.next_event_id - 1)`},
	{"J-3 an activity is scheduled once and has one outcome", `
		SELECT r.workflow_id || ', activity ' || a.id || ': scheduled ' || a.scheduled || ' times, ' || a.outcomes || ' outcomes'
		FROM (
			SELECT run_id, (payload->>'activityId')::bigint AS id,
				count(*) FILTER (WHERE type = 'ActivityScheduled') AS scheduled,
				count(*) FILTER (WHERE type <> 'ActivityScheduled') AS outcomes
			FROM history_events
			WHERE type IN ('ActivityScheduled', 'ActivityCompleted', 'ActivityFailed', 'ActivityCancelled')
			GROUP BY 1, 2
		) a JOIN runs r ON r.id = a.run_id
		WHERE a.scheduled <> 1 OR a.outcomes > 1`},
	{"J-4 a timer never fires early, and fires once", `
		SELECT r.workflow_id || ', timer ' || (s.payload->>'timerId') || ': due at ' || (s.payload->>'fireAt') || ', fired ' || f.n ||
			' times, first at ' || f.first
		FROM history_events s
		JOIN runs r ON r.id = s.run_id
		JOIN (
			SELECT run_id, payload->>'timerId' AS id, count(*) AS n, min(created_at) AS first
			FROM history_events WHERE type = 'TimerFired' GROUP BY 1, 2
		) f ON f.run_id = s.run_id AND f.id = s.payload->>'timerId'
		WHERE s.type = 'TimerStarted' AND (f.n > 1 OR f.first < (s.payload->>'fireAt')::timestamptz)`},
	{"J-5 a result comes from the last worker that got the task, before its lease ended", `
		SELECT r.workflow_id || ', event ' || e.event_id || ' (' || e.type || '): ' || CASE
			WHEN l.token IS NULL THEN 'nobody ever had this lease'
			WHEN l.expires_at <= e.created_at THEN l.worker_id || ' reported ' || (e.created_at - l.expires_at) || ' after its lease had ended'
			ELSE l.worker_id || ' reported attempt ' || l.attempt || ' after the task had been given to another worker' END
		FROM history_events e
		JOIN runs r ON r.id = e.run_id
		LEFT JOIN leases l ON l.token = e.lease_token
		WHERE e.lease_token IS NOT NULL AND (
			l.token IS NULL OR l.expires_at <= e.created_at
			OR EXISTS (SELECT 1 FROM leases later WHERE later.task_id = l.task_id AND later.number > l.number))`},
	{"a closed run leaves no work behind", `
		SELECT r.workflow_id || ' is ' || r.status || ', but has an open ' || o.what FROM runs r JOIN (
			SELECT run_id, kind || ' task' AS what FROM tasks
			UNION ALL SELECT run_id, 'timer' FROM timers WHERE status = 'pending'
		) o ON o.run_id = r.id WHERE r.status <> 'running'`},
}

func (r *Report) checkDatabase(ctx context.Context, db *pgx.Conn, orders []AcceptedOrder) error {
	numbers := make([]string, len(orders))
	for i, o := range orders {
		numbers[i] = o.Number
	}
	details, err := texts(ctx, db, `
		SELECT o.number || ' was accepted, and has ' || count(r.id) || ' runs' FROM unnest($1::text[]) AS o (number)
		LEFT JOIN runs r ON r.workflow_id = o.number GROUP BY o.number HAVING count(r.id) <> 1`, numbers)
	if err != nil {
		return err
	}
	r.rule("J-1 every accepted order has its run", details)
	for _, rule := range databaseRules {
		details, err := texts(ctx, db, rule.query)
		if err != nil {
			return fmt.Errorf("%s: %w", rule.name, err)
		}
		r.rule(rule.name, details)
	}

	rows, _ := db.Query(ctx, "SELECT workflow_type || ' ' || status, count(*) FROM runs GROUP BY 1")
	var key string
	var n int64
	if _, err := pgx.ForEachRow(rows, []any{&key, &n}, func() error { r.Runs[key] = n; return nil }); err != nil {
		return err
	}
	return db.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM history_events),
			(SELECT count(*) FROM history_events WHERE type = 'ActivityScheduled'),
			(SELECT count(*) FROM history_events WHERE type = 'TimerFired'),
			(SELECT count(*) FROM leases),
			(SELECT count(*) FROM leases WHERE taken_back),
			(SELECT coalesce(max(extract(epoch FROM f.created_at - (s.payload->>'fireAt')::timestamptz)) * 1000, 0)::float8
				FROM history_events f JOIN history_events s ON s.run_id = f.run_id AND s.event_id = (f.payload->>'startedEventId')::bigint
				WHERE f.type = 'TimerFired')`,
	).Scan(&r.Events, &r.Activities, &r.Timers, &r.Leases, &r.TakenBack, &r.MaxTimerLagMS)
}

func texts(ctx context.Context, db *pgx.Conn, query string, args ...any) ([]string, error) {
	rows, _ := db.Query(ctx, query, args...)
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// order is what the services did for one order.
type order struct {
	effects  []Record
	payments map[string]*payment
}

type payment struct {
	tickets, refunds int
}

func (o *order) count(operation string) (n int) {
	for _, e := range o.effects {
		if e.Operation == operation {
			n++
		}
	}
	return n
}

func (o *order) has(operation string) bool { return o.count(operation) > 0 }

// group sorts the effects by order.
func group(effects []Record) map[string]*order {
	orders := map[string]*order{}
	for _, e := range effects {
		o := orders[e.Body.Order]
		if o == nil {
			o = &order{payments: map[string]*payment{}}
			orders[e.Body.Order] = o
		}
		o.effects = append(o.effects, e)
		pay := func(id string) *payment {
			if o.payments[id] == nil {
				o.payments[id] = &payment{}
			}
			return o.payments[id]
		}
		switch e.Operation {
		case opPay:
			pay(e.Answer.ID)
		case opIssue:
			pay(e.Body.Payment).tickets++
		case opRefund:
			pay(e.Body.Payment).refunds++
		}
	}
	return orders
}

func (r *Report) checkServices(calls, effects []Record) {
	r.Calls, r.Effects = len(calls), len(effects)
	used := map[string]bool{}
	for _, c := range calls {
		key := c.Operation + " " + c.Key
		if used[key] {
			r.RepeatedCalls++
		}
		used[key] = true
	}

	var twice, perOrder, unpaid, seats []string
	seen := map[string]bool{}
	paid := map[string]bool{}
	for _, e := range effects {
		key := e.Operation + " " + e.Key
		if seen[key] {
			twice = append(twice, key+" had an effect twice")
		}
		seen[key] = true
		if e.Operation == opPay {
			paid[e.Answer.ID] = true
			r.Payments++
		}
	}
	for number, o := range group(effects) {
		for _, operation := range []string{opLock, opRelease, opBill, opIssue, opWhatsApp, opSMS} {
			if n := o.count(operation); n > 1 {
				perOrder = append(perOrder, fmt.Sprintf("%s: %s had %d effects", number, operation, n))
			}
		}
		for id, p := range o.payments {
			r.Tickets += p.tickets
			r.Refunds += p.refunds
			if !paid[id] {
				unpaid = append(unpaid, fmt.Sprintf("%s: a ticket or a refund for the unknown payment %q", number, id))
			} else if p.tickets+p.refunds != 1 {
				unpaid = append(unpaid, fmt.Sprintf("%s: payment %s led to %d tickets and %d refunds", number, id, p.tickets, p.refunds))
			}
		}
		if o.has(opLock) && o.has(opIssue) == o.has(opRelease) {
			seats = append(seats, fmt.Sprintf("%s: ticket issued: %v, seat released: %v", number, o.has(opIssue), o.has(opRelease)))
		}
	}
	for _, list := range [][]string{perOrder, unpaid, seats} {
		sort.Strings(list)
	}
	r.rule("an idempotency key has at most one effect", twice)
	r.rule("a step has at most one effect per order", perOrder)
	r.rule("every payment ends as exactly one ticket or one refund", unpaid)
	r.rule("a seat is released if and only if there is no ticket", seats)
}

// compare holds the history against the world outside.
func (r *Report) compare(ctx context.Context, db *pgx.Conn, effects []Record) error {
	happened := map[string]bool{}
	tickets := map[string]string{}
	for _, e := range effects {
		happened[e.Key] = true
		if e.Operation == opIssue {
			tickets[e.Body.Order] = e.Answer.Number
		}
	}

	// Refunds are identified by the payment, all other steps by the run and the activity.
	rows, _ := db.Query(ctx, `
		SELECT
			r.workflow_id || ': ' || (s.payload->>'activityType'),
			CASE s.payload->>'activityType' WHEN 'refund' THEN 'refund:' || (s.payload->'input'->>'pembayaran')
				ELSE s.run_id || ':' || (s.payload->>'activityId') END,
			EXISTS (SELECT 1 FROM history_events c WHERE c.run_id = s.run_id AND c.type = 'ActivityCompleted'
				AND c.payload->>'activityId' = s.payload->>'activityId')
		FROM history_events s JOIN runs r ON r.id = s.run_id
		WHERE s.type = 'ActivityScheduled'`)
	var invented, unknown []string
	ordered := map[string]bool{}
	var step, key string
	var completed bool
	_, err := pgx.ForEachRow(rows, []any{&step, &key, &completed}, func() error {
		ordered[key] = true
		if completed && !happened[key] {
			invented = append(invented, step+" is recorded as completed, but it never happened")
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, e := range effects {
		if e.Operation != opPay && !ordered[e.Key] {
			unknown = append(unknown, fmt.Sprintf("%s: %s happened, but no history has ordered it", e.Body.Order, e.Operation))
		}
	}
	r.rule("everything that is recorded as completed has happened", invented)
	r.rule("everything that has happened was ordered by a stored event", unknown)

	var wrong []string
	var workflowID string
	rows, _ = db.Query(ctx, `
		SELECT workflow_id, coalesce(result->'tiket'->>'nomor', '') FROM runs WHERE workflow_type = 'pesanTiket'`)
	var ticket string
	_, err = pgx.ForEachRow(rows, []any{&workflowID, &ticket}, func() error {
		if tickets[workflowID] != ticket {
			wrong = append(wrong, fmt.Sprintf("%s: the run says %q, the ticket service says %q", workflowID, ticket, tickets[workflowID]))
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.rule("a run knows the ticket that was issued", wrong)
	return nil
}

// String formats the report for people.
func (r *Report) String() string {
	var b strings.Builder
	line := func(name, format string, args ...any) {
		fmt.Fprintf(&b, "  %-12s "+format+"\n", append([]any{name}, args...)...)
	}
	names := make([]string, 0, len(r.Runs))
	for name := range r.Runs {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		names[i] = fmt.Sprintf("%d %s", r.Runs[name], name)
	}
	line("runs", "%s", strings.Join(names, ", "))
	line("history", "%d events, %d activities, %d timers fired, the latest %.0f ms late", r.Events, r.Activities, r.Timers, r.MaxTimerLagMS)
	line("leases", "%d handed out, %d taken back", r.Leases, r.TakenBack)
	line("services", "%d calls, %d of them repeated, %d effects", r.Calls, r.RepeatedCalls, r.Effects)
	line("payments", "%d: %d tickets, %d refunds", r.Payments, r.Tickets, r.Refunds)
	line("check", "%d rules, %d violations", r.Rules, r.ViolationCount)
	for _, v := range r.Violations {
		fmt.Fprintf(&b, "    %s\n      %s\n", v.Rule, v.Detail)
	}
	return b.String()
}
