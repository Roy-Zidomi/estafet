package check_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/Roy-Zidomi/estafet/chaos/check"
	"github.com/Roy-Zidomi/estafet/internal/testdb"
)

// A checker that never complains proves nothing. These tests plant one violation after the other in a small world that is
// otherwise in order, and expect the right rule to notice it.

const (
	sold    = "00000000-0000-4000-8000-000000000001" // order A: paid, ticket T1
	expired = "00000000-0000-4000-8000-000000000002" // order B: not paid in time, seat released
	refund  = "00000000-0000-4000-8000-000000000003" // the late payment of order B
)

const healthy = `
INSERT INTO runs (id, workflow_id, workflow_type, task_queue, status, next_event_id, result, start_request_id, created_at, closed_at) VALUES
	('` + sold + `', 'A', 'pesanTiket', 'q', 'completed', 8, '{"tiket": {"nomor": "T1"}}', 'a', now(), now()),
	('` + expired + `', 'B', 'pesanTiket', 'q', 'completed', 9, '{"status": "kedaluwarsa"}', 'b', now(), now()),
	('` + refund + `', 'refund-P2', 'refundTerlambat', 'q', 'completed', 5, NULL, 'c', now(), now());

INSERT INTO leases (token, task_id, run_id, kind, activity_id, attempt, worker_id, leased_at, expires_at) VALUES
	('00000000-0000-4000-8000-0000000000a1', '00000000-0000-4000-8000-0000000000f1', '` + sold + `', 'activity', 1, 1, 'w1', now() - interval '9 s', now() - interval '4 s'),
	('00000000-0000-4000-8000-0000000000a2', '00000000-0000-4000-8000-0000000000f1', '` + sold + `', 'activity', 1, 2, 'w2', now() - interval '3 s', now() + interval '2 s');

INSERT INTO history_events (run_id, event_id, type, payload, lease_token, created_at) VALUES
	('` + sold + `', 1, 'RunStarted', '{}', NULL, now()),
	('` + sold + `', 2, 'ActivityScheduled', '{"activityId": 1, "activityType": "kunciKursi", "input": {}}', NULL, now()),
	('` + sold + `', 3, 'ActivityCompleted', '{"activityId": 1, "scheduledEventId": 2}', '00000000-0000-4000-8000-0000000000a2', now()),
	('` + sold + `', 4, 'SignalReceived', '{}', NULL, now()),
	('` + sold + `', 5, 'ActivityScheduled', '{"activityId": 2, "activityType": "terbitkanTiket", "input": {"pembayaran": "P1"}}', NULL, now()),
	('` + sold + `', 6, 'ActivityCompleted', '{"activityId": 2, "scheduledEventId": 5}', NULL, now()),
	('` + sold + `', 7, 'RunCompleted', '{}', NULL, now()),
	('` + expired + `', 1, 'RunStarted', '{}', NULL, now()),
	('` + expired + `', 2, 'ActivityScheduled', '{"activityId": 1, "activityType": "kunciKursi", "input": {}}', NULL, now()),
	('` + expired + `', 3, 'ActivityCompleted', '{"activityId": 1, "scheduledEventId": 2}', NULL, now()),
	('` + expired + `', 4, 'TimerStarted', json_build_object('timerId', 1, 'fireAt', now() - interval '1 ms'), NULL, now() - interval '9 s'),
	('` + expired + `', 5, 'TimerFired', '{"timerId": 1, "startedEventId": 4}', NULL, now()),
	('` + expired + `', 6, 'ActivityScheduled', '{"activityId": 2, "activityType": "lepasKursi", "input": {}}', NULL, now()),
	('` + expired + `', 7, 'ActivityCompleted', '{"activityId": 2, "scheduledEventId": 6}', NULL, now()),
	('` + expired + `', 8, 'RunCompleted', '{}', NULL, now()),
	('` + refund + `', 1, 'RunStarted', '{}', NULL, now()),
	('` + refund + `', 2, 'ActivityScheduled', '{"activityId": 1, "activityType": "refund", "input": {"pembayaran": "P2"}}', NULL, now()),
	('` + refund + `', 3, 'ActivityCompleted', '{"activityId": 1, "scheduledEventId": 2}', NULL, now()),
	('` + refund + `', 4, 'RunCompleted', '{}', NULL, now());
ALTER TABLE history_events DISABLE TRIGGER history_events_append_only;`

var effects = []string{
	`{"operasi": "kursi/kunci", "kunci": "` + sold + `:1", "isi": {"pesanan": "A"}, "jawaban": {}}`,
	`{"operasi": "pembayaran/bayar", "kunci": "customer-A", "isi": {"pesanan": "A"}, "jawaban": {"id": "P1"}}`,
	`{"operasi": "tiket/terbitkan", "kunci": "` + sold + `:2", "isi": {"pesanan": "A", "pembayaran": "P1"}, "jawaban": {"nomor": "T1"}}`,
	`{"operasi": "kursi/kunci", "kunci": "` + expired + `:1", "isi": {"pesanan": "B"}, "jawaban": {}}`,
	`{"operasi": "kursi/lepas", "kunci": "` + expired + `:2", "isi": {"pesanan": "B"}, "jawaban": {}}`,
	`{"operasi": "pembayaran/bayar", "kunci": "customer-B", "isi": {"pesanan": "B"}, "jawaban": {"id": "P2"}}`,
	`{"operasi": "pembayaran/refund", "kunci": "refund:P2", "isi": {"pesanan": "B", "pembayaran": "P2"}, "jawaban": {}}`,
}

func TestCheck(t *testing.T) {
	without := func(text string) func([]string) []string {
		return func(all []string) (rest []string) {
			for _, line := range all {
				if !strings.Contains(line, text) {
					rest = append(rest, line)
				}
			}
			return rest
		}
	}
	with := func(line string) func([]string) []string {
		return func(all []string) []string { return append(all, line) }
	}
	for _, c := range []struct {
		name    string
		sql     string
		effects func([]string) []string
		want    string // the only rule that is broken, empty if there is none
	}{
		{name: "a world in order"},
		{
			name: "an accepted order without a run",
			sql:  `UPDATE runs SET workflow_id = 'C' WHERE workflow_id = 'B'`, want: "J-1 every accepted order has its run",
		},
		{
			name: "a run that never ends",
			sql: `UPDATE runs SET status = 'running', closed_at = NULL, next_event_id = 4 WHERE workflow_id = 'refund-P2';
				DELETE FROM history_events WHERE run_id = '` + refund + `' AND event_id = 4`,
			want: "every run ends",
		},
		{
			name: "a gap in the history",
			sql:  `DELETE FROM history_events WHERE type = 'SignalReceived'`, want: "J-2 event numbers are 1, 2, 3, ... without gaps",
		},
		{
			name: "an event after the end",
			sql: `INSERT INTO history_events (run_id, event_id, type, payload, created_at) VALUES ('` + sold + `', 8, 'SignalReceived', '{}', now());
				UPDATE runs SET next_event_id = 9 WHERE workflow_id = 'A'`,
			want: "J-2 a history starts once and ends once, and the end matches the status",
		},
		{
			name: "a result that is recorded twice",
			sql: `UPDATE history_events SET type = 'ActivityCompleted', payload = '{"activityId": 1, "scheduledEventId": 2}'
				WHERE type = 'SignalReceived'`,
			want: "J-3 an activity is scheduled once and has one outcome",
		},
		{
			name: "a timer that fires early",
			sql: `UPDATE history_events SET payload = json_build_object('timerId', 1, 'fireAt', now() + interval '1 s')
				WHERE type = 'TimerStarted'`,
			want: "J-4 a timer never fires early, and fires once",
		},
		{
			name: "a late result, while another worker has the task",
			sql: `UPDATE history_events SET lease_token = '00000000-0000-4000-8000-0000000000a1', created_at = now() - interval '5 s'
				WHERE lease_token IS NOT NULL`,
			want: "J-5 a result comes from the last worker that got the task, before its lease ended",
		},
		{
			name: "a result after the end of the lease",
			sql:  `UPDATE history_events SET created_at = now() + interval '3 s' WHERE lease_token IS NOT NULL`,
			want: "J-5 a result comes from the last worker that got the task, before its lease ended",
		},
		{
			name: "a lease that nobody had",
			sql:  `UPDATE history_events SET lease_token = gen_random_uuid() WHERE lease_token IS NOT NULL`,
			want: "J-5 a result comes from the last worker that got the task, before its lease ended",
		},
		{
			name: "a timer that outlives its run",
			sql: `INSERT INTO timers (run_id, timer_id, fire_at, status, started_event_id)
				VALUES ('` + expired + `', 1, now(), 'pending', 4)`,
			want: "a closed run leaves no work behind",
		},
		{name: "the same key has an effect twice", effects: with(effects[0]), want: "an idempotency key has at most one effect"},
		{
			name: "a second ticket for the same payment", want: "every payment ends as exactly one ticket or one refund",
			effects: with(strings.ReplaceAll(effects[2], sold+":2", "other")),
		},
		{
			name: "a second bill under another key", want: "a step has at most one effect per order",
			effects: func(all []string) []string {
				bill := strings.ReplaceAll(all[0], "kursi/kunci", "pembayaran/tagihan")
				return append(all, bill, strings.ReplaceAll(bill, sold+":1", sold+":2"))
			},
		},
		{name: "a payment without a ticket or a refund", effects: without("refund:P2"), want: "every payment ends as exactly one ticket or one refund"},
		{name: "a seat that is never released", effects: without("kursi/lepas"), want: "a seat is released if and only if there is no ticket"},
		{
			name: "a result of something that never happened", want: "everything that is recorded as completed has happened",
			effects: func(all []string) []string { return append(all[:3:3], all[4:]...) },
		},
		{
			name: "an effect that nobody has ordered", want: "everything that has happened was ordered by a stored event",
			effects: with(`{"operasi": "sms/kirim", "kunci": "other", "isi": {"pesanan": "A"}, "jawaban": {}}`),
		},
		{
			name: "a run with the wrong ticket", sql: `UPDATE runs SET result = '{"tiket": {"nomor": "T2"}}' WHERE workflow_id = 'A'`,
			want: "a run knows the ticket that was issued",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := database(t)
			if err := check.InstallRecorder(ctx, db); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, healthy+c.sql); err != nil {
				t.Fatal(err)
			}
			log := effects
			if c.effects != nil {
				log = c.effects(effects)
			}
			dir := t.TempDir()
			for name, lines := range map[string][]string{
				check.OrdersFile: {`{"number": "A"}`, `{"number": "B"}`}, check.CallsFile: log, check.EffectsFile: log,
			} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.Join(lines, "\n")), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			report, err := check.Run(ctx, db, dir)
			if err != nil {
				t.Fatal(err)
			}
			broken := map[string]bool{}
			for _, v := range report.Violations {
				broken[v.Rule] = true
			}
			if c.want != "" && !broken[c.want] {
				t.Errorf("nobody noticed: %s\n%s", c.want, report)
			}
			delete(broken, c.want)
			if c.want == "" && len(broken) > 0 {
				t.Errorf("complaints about a world in order:\n%s", report)
			}
			t.Log(report)
		})
	}
}

// database returns a connection to a new database with the schema of Estafet.
func database(t *testing.T) *pgx.Conn {
	t.Helper()
	db, err := pgx.Connect(t.Context(), testdb.New(t).Pool().Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	return db
}
