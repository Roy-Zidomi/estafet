//go:build unix

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Roy-Zidomi/estafet/chaos/check"
)

const apiKey = "chaos"

// World is a complete installation: PostgreSQL, servers, workers, the shop and the services. Every connection between
// them goes through a proxy, so that it can be cut.
type World struct {
	size     Size
	dir      string
	log      *os.File
	postgres *Postgres

	processes map[string]*Process
	links     map[string][]*Proxy // the network of a worker or a server
	addresses []string            // of the servers, without a proxy
	metrics   []string
	shop      string
	services  string

	mu          sync.Mutex
	started     time.Time
	problems    []string
	lateReports float64
	faults      map[string]int
}

// NewWorld starts everything and waits until it is ready.
func NewWorld(ctx context.Context, size Size, seed uint64, dir string) (*World, error) {
	log, err := os.Create(filepath.Join(dir, "chaos.log")) //nolint:gosec // chosen by the user of this tool
	if err != nil {
		return nil, err
	}
	w := &World{
		size: size, dir: dir, log: log, started: time.Now(),
		processes: map[string]*Process{}, links: map[string][]*Proxy{}, faults: map[string]int{},
	}
	if w.postgres, err = StartPostgres(ctx); err != nil {
		return nil, err
	}
	if err := w.start(ctx, seed); err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

func (w *World) start(ctx context.Context, seed uint64) error {
	database, err := w.postgres.Address(ctx)
	if err != nil {
		return err
	}
	migrate := exec.CommandContext(ctx, "bin/estafet", "migrate")
	migrate.Env = append(os.Environ(), "ESTAFET_DATABASE_URL="+databaseURL(database))
	if out, err := migrate.CombinedOutput(); err != nil {
		return fmt.Errorf("migrate: %w\n%s", err, out)
	}
	db, err := w.postgres.Connect(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close(ctx) }()
	if err := check.InstallRecorder(ctx, db); err != nil {
		return fmt.Errorf("flight recorder: %w", err)
	}

	ports, err := freePorts(2*w.size.Servers + 2)
	if err != nil {
		return err
	}
	for i := range w.size.Servers {
		link, err := NewProxy(database)
		if err != nil {
			return err
		}
		name := fmt.Sprintf("server-%d", i)
		w.links[name] = []*Proxy{link}
		api, metrics := ports[2*i], ports[2*i+1]
		w.addresses = append(w.addresses, api)
		w.metrics = append(w.metrics, "http://"+metrics+"/metrics")
		if err := w.add(name, "bin/estafet", []string{"serve"},
			"ESTAFET_DATABASE_URL="+databaseURL(link.Address()), "ESTAFET_API_KEYS="+apiKey,
			"ESTAFET_LISTEN="+api, "ESTAFET_METRICS_LISTEN="+metrics, "ESTAFET_WORKFLOW_TASK_LEASE=5s"); err != nil {
			return err
		}
	}

	shop, services := ports[len(ports)-2], ports[len(ports)-1]
	w.shop, w.services = "http://"+shop, "http://"+services
	if err := w.addNode("services", "layanan", nil,
		"PORT="+port(services), "WEBHOOK_URL="+w.shop+"/webhook/pembayaran", "CATATAN_DIR="+w.dir,
		// Now and then a call fails, its answer gets lost, or it takes longer than anybody waits.
		fmt.Sprintf(`GANGGUAN={"gagal": 0.03, "hilang": 0.03, "lambat": 0.01, "lambatMs": 6000, "seed": %d}`, seed)); err != nil {
		return err
	}
	if err := w.addNode("shop", "toko", nil, "PORT="+port(shop)); err != nil {
		return err
	}
	for i := range w.size.Workers {
		name := fmt.Sprintf("worker-%d", i)
		link, err := NewProxy(services)
		if err != nil {
			return err
		}
		if err := w.addNode(name, "worker", []*Proxy{link}, "LAYANAN_URL=http://"+link.Address()+"/"); err != nil {
			return err
		}
	}
	return w.waitUntilReady(ctx)
}

// addNode starts a program of the bus ticket example, with a network of its own.
func (w *World) addNode(name, program string, links []*Proxy, env ...string) error {
	var servers []string
	for _, address := range w.addresses {
		link, err := NewProxy(address)
		if err != nil {
			return err
		}
		links = append(links, link)
		servers = append(servers, link.Address())
	}
	w.links[name] = links
	return w.add(name, "node", []string{"examples/tiket/src/" + program + ".ts"},
		append(env, "ESTAFET_ADDRESS=ipv4:"+strings.Join(servers, ","), "ESTAFET_API_KEY="+apiKey)...)
}

func (w *World) add(name, path string, args []string, env ...string) error {
	log, err := os.Create(filepath.Join(w.dir, name+".log")) //nolint:gosec // chosen by the user of this tool
	if err != nil {
		return err
	}
	p := &Process{name: name, path: path, args: args, env: env, log: log}
	p.died = func(name string, err error) {
		// Nobody has killed it, so this is a bug. Start it again, as any supervisor does, and report it in the end.
		w.problem("%s ended on its own: %v", name, err)
		if err := p.Start(); err != nil {
			w.problem("%v", err)
		}
	}
	w.processes[name] = p
	return p.Start()
}

func (w *World) waitUntilReady(ctx context.Context) error {
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	for _, url := range append([]string{w.shop + "/siap", w.services + "/siap"}, w.metrics...) {
		for {
			if code, err := call(ctx, http.MethodGet, url, "", nil, nil); err == nil && code == http.StatusOK {
				break
			}
			if err := sleepUntil(ctx, time.Now().Add(50*time.Millisecond)); err != nil {
				return fmt.Errorf("%s does not answer: %w", url, err)
			}
		}
	}
	return nil
}

func (w *World) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(w.log, "%7.2fs  %s\n", time.Since(w.started).Seconds(), fmt.Sprintf(format, args...))
}

func (w *World) problem(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	w.logf("PROBLEM %s", text)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.problems = append(w.problems, text)
}

// Break applies all faults, each at its time, and returns when everything works again.
func (w *World) Break(ctx context.Context, start time.Time, faults []Fault) {
	var all sync.WaitGroup
	for _, f := range faults {
		all.Go(func() {
			if sleepUntil(ctx, start.Add(f.At)) != nil {
				return
			}
			w.logf("%s %s for %s", f.Kind, f.Target, f.For.Round(time.Millisecond))
			repair, err := w.fail(ctx, f)
			if err != nil {
				w.problem("%s %s: %v", f.Kind, f.Target, err)
				return
			}
			w.mu.Lock()
			w.faults[f.Kind+" "+strings.TrimRight(f.Target, "-0123456789")]++
			w.mu.Unlock()
			_ = sleepUntil(ctx, start.Add(f.At+f.For))
			if err := repair(); err != nil {
				w.problem("repair %s: %v", f.Target, err)
			}
			w.logf("%s is back", f.Target)
		})
	}
	all.Wait()
}

func (w *World) fail(ctx context.Context, f Fault) (repair func() error, err error) {
	if f.Target == "postgres" {
		if f.Kind == kill {
			err = w.postgres.Kill(ctx)
		} else {
			err = w.postgres.Stop(ctx)
		}
		return func() error { return w.restartPostgres(context.WithoutCancel(ctx)) }, err
	}
	process := w.processes[f.Target]
	switch f.Kind {
	case kill:
		w.collectLateReports(f.Target)
		process.Kill()
		return process.Start, nil
	case pause:
		process.Pause()
		return func() error { process.Resume(); return nil }, nil
	case cut, freeze:
		state := linkCut
		if f.Kind == freeze {
			state = linkFrozen
		}
		w.setLinks(f.Target, state)
		return func() error { w.setLinks(f.Target, linkUp); return nil }, nil
	}
	return nil, fmt.Errorf("unknown kind of fault %q", f.Kind)
}

func (w *World) setLinks(name string, state linkState) {
	for _, link := range w.links[name] {
		link.Set(state)
	}
}

func (w *World) restartPostgres(ctx context.Context) error {
	if err := w.postgres.Start(ctx); err != nil {
		return err
	}
	address, err := w.postgres.Address(ctx)
	if err != nil {
		return err
	}
	for i := range w.size.Servers {
		w.links[fmt.Sprintf("server-%d", i)][0].SetTarget(address)
	}
	return nil
}

// collectLateReports reads how many late results a server has turned away. The number dies with the process.
func (w *World) collectLateReports(name string) {
	number, isServer := strings.CutPrefix(name, "server-")
	if !isServer {
		return
	}
	i, _ := strconv.Atoi(number)
	client := http.Client{Timeout: time.Second}
	response, err := client.Get(w.metrics[i])
	if err != nil {
		return // it is not up
	}
	defer func() { _ = response.Body.Close() }()
	for lines := bufio.NewScanner(response.Body); lines.Scan(); {
		if text := lines.Text(); strings.HasPrefix(text, "estafet_late_reports_total{") {
			value, _ := strconv.ParseFloat(text[strings.LastIndex(text, " ")+1:], 64)
			w.mu.Lock()
			w.lateReports += value
			w.mu.Unlock()
		}
	}
}

// WaitUntilQuiet waits until all runs have ended and all payments have been reported to the shop.
func (w *World) WaitUntilQuiet(ctx context.Context, patience time.Duration) (*pgx.Conn, error) {
	db, err := w.connect(ctx)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(patience)
	for {
		var log struct {
			Pending int `json:"webhookTertunda"`
		}
		open := -1
		// First the payments, then the runs: a payment that comes in can start a run.
		_, err := call(ctx, http.MethodGet, w.services+"/catatan?pesanan=-", "", nil, &log)
		if err == nil {
			err = db.QueryRow(ctx, "SELECT count(*) FROM runs WHERE status = 'running'").Scan(&open)
		}
		if err == nil && log.Pending == 0 && open == 0 {
			return db, nil
		}
		if time.Now().After(deadline) {
			w.problem("after %s there are still %d open runs and %d payments on their way (%v)", patience, open, log.Pending, err)
			return db, nil
		}
		if err := sleepUntil(ctx, time.Now().Add(200*time.Millisecond)); err != nil {
			return nil, err
		}
	}
}

func (w *World) connect(ctx context.Context) (*pgx.Conn, error) {
	var err error
	for range 100 {
		var db *pgx.Conn
		if db, err = w.postgres.Connect(ctx); err == nil {
			return db, nil
		}
		if err := sleepUntil(ctx, time.Now().Add(100*time.Millisecond)); err != nil {
			return nil, err
		}
	}
	return nil, err
}

// Stop ends all programs in an orderly way. Every one of them has to end by itself and without an error.
func (w *World) Stop() {
	for i := range w.size.Servers {
		w.collectLateReports(fmt.Sprintf("server-%d", i))
	}
	for _, prefix := range []string{"worker", "shop", "services", "server-"} {
		var group sync.WaitGroup
		for name, process := range w.processes {
			if !strings.HasPrefix(name, prefix) {
				continue
			}
			group.Go(func() {
				err := process.Stop(20 * time.Second)
				// The shop and the services have nothing to finish, so the signal ends them.
				var exit *exec.ExitError
				if errors.As(err, &exit) && !exit.Exited() && (name == "shop" || name == "services") {
					err = nil
				}
				if err != nil {
					w.problem("%s did not stop well: %v", name, err)
				}
			})
		}
		group.Wait()
	}
}

// Close removes everything that is still there.
func (w *World) Close() {
	for _, process := range w.processes {
		process.Kill()
		_ = process.log.Close()
	}
	for _, links := range w.links {
		for _, link := range links {
			link.Close()
		}
	}
	if err := w.postgres.Remove(); err != nil {
		fmt.Fprintln(os.Stderr, "remove PostgreSQL:", err)
	}
	_ = w.log.Close()
}

// freePorts finds addresses below the range that the system uses for outgoing connections. Otherwise somebody could take
// the port of a server while it is down.
func freePorts(n int) ([]string, error) {
	var addresses []string
	for port := 20_000 + os.Getpid()%50*200; len(addresses) < n && port < 32_000; port++ {
		address := fmt.Sprintf("127.0.0.1:%d", port)
		listener, err := net.Listen("tcp", address)
		if err != nil {
			continue
		}
		_ = listener.Close()
		addresses = append(addresses, address)
	}
	if len(addresses) < n {
		return nil, errors.New("no free ports")
	}
	return addresses, nil
}

func port(address string) string {
	_, port, _ := net.SplitHostPort(address)
	return port
}
