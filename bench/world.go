//go:build unix

package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Roy-Zidomi/estafet/internal/lab"
	pb "github.com/Roy-Zidomi/estafet/server/gen/estafet/v1"
)

const apiKey = "bench"

// Size describes the installation.
type Size struct {
	Binary  string `json:"binary"`
	Servers int    `json:"servers"`
	Workers int    `json:"workers"`
	// Also find out which statements the database executes. This costs a little time.
	Statements bool `json:"statements"`
}

// World is a complete installation of Estafet.
type World struct {
	size     Size
	dir      string
	postgres *lab.Postgres
	db       *pgx.Conn
	servers  []*lab.Process
	workers  []*lab.Process
	clients  []pb.ClientServiceClient
	next     atomic.Uint64 // the number of the last workflow
}

// NewWorld starts PostgreSQL, the servers and the workers.
func NewWorld(ctx context.Context, size Size, dir string) (*World, error) {
	var settings []string
	if size.Statements {
		settings = append(settings, "shared_preload_libraries=pg_stat_statements")
	}
	postgres, err := lab.StartPostgres(ctx, settings...)
	if err != nil {
		return nil, err
	}
	w := &World{dir: dir, postgres: postgres, size: size}
	if err := w.start(ctx, size); err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

func (w *World) start(ctx context.Context, size Size) error {
	database, err := w.postgres.Address(ctx)
	if err != nil {
		return err
	}
	if err := lab.Migrate(ctx, size.Binary, database); err != nil {
		return err
	}
	if w.db, err = w.postgres.Connect(ctx); err != nil {
		return err
	}
	if size.Statements {
		if _, err := w.db.Exec(ctx, "CREATE EXTENSION pg_stat_statements"); err != nil {
			return err
		}
	}
	ports, err := lab.FreePorts(2 * size.Servers)
	if err != nil {
		return err
	}
	var addresses []string
	for i := range size.Servers {
		api, metrics := ports[2*i], ports[2*i+1]
		server, err := w.add(fmt.Sprintf("server-%d", i), size.Binary, []string{"serve"},
			"ESTAFET_DATABASE_URL="+lab.DatabaseURL(database), "ESTAFET_API_KEYS="+apiKey,
			"ESTAFET_LISTEN="+api, "ESTAFET_METRICS_LISTEN="+metrics)
		if err != nil {
			return err
		}
		if err := lab.WaitForOK(ctx, "http://"+metrics+"/metrics", 30*time.Second); err != nil {
			return err
		}
		conn, err := grpc.NewClient(api, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		w.servers = append(w.servers, server)
		w.clients = append(w.clients, pb.NewClientServiceClient(conn))
		addresses = append(addresses, api)
	}
	for i := range size.Workers {
		worker, err := w.add(fmt.Sprintf("worker-%d", i), "node", []string{"bench/worker.ts"},
			"ESTAFET_ADDRESS=ipv4:"+strings.Join(addresses, ","), "ESTAFET_API_KEY="+apiKey)
		if err != nil {
			return err
		}
		w.workers = append(w.workers, worker)
	}
	return nil
}

func (w *World) add(name, path string, args []string, env ...string) (*lab.Process, error) {
	log, err := os.Create(filepath.Join(w.dir, name+".log")) //nolint:gosec // chosen by the user of this tool
	if err != nil {
		return nil, err
	}
	p := &lab.Process{Name: name, Path: path, Args: args, Env: env, Log: log}
	p.Died = func(name string, err error) {
		fmt.Fprintf(os.Stderr, "bench: %s ended on its own: %v, see %s\n", name, err, log.Name())
	}
	return p, p.Start()
}

// Close stops everything.
func (w *World) Close() {
	for _, p := range append(w.workers, w.servers...) {
		p.Kill()
		_ = p.Log.Close()
	}
	if err := w.postgres.Remove(); err != nil {
		fmt.Fprintln(os.Stderr, "remove PostgreSQL:", err)
	}
}

// Machine describes where the numbers come from.
type Machine struct {
	CPU      string  `json:"cpu"`
	Threads  int     `json:"threads"`
	MemoryGB float64 `json:"memoryGB"`
	Kernel   string  `json:"kernel"`
	Postgres string  `json:"postgres"`
	Go       string  `json:"go"`
	Node     string  `json:"node"`
}

func (m Machine) String() string {
	return fmt.Sprintf("%s, %d threads, %.1f GB of memory, Linux %s, PostgreSQL %s, %s, Node %s",
		m.CPU, m.Threads, m.MemoryGB, m.Kernel, m.Postgres, m.Go, m.Node)
}

func describeMachine(ctx context.Context, db *pgx.Conn) (Machine, error) {
	m := Machine{Threads: runtime.NumCPU(), Go: runtime.Version()}
	m.CPU = valueIn("/proc/cpuinfo", "model name")
	var kilobytes float64
	_, _ = fmt.Sscanf(valueIn("/proc/meminfo", "MemTotal"), "%f", &kilobytes)
	m.MemoryGB = kilobytes / (1 << 20)
	if kernel, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		m.Kernel = strings.TrimSpace(string(kernel))
	}
	node, err := exec.CommandContext(ctx, "node", "--version").Output()
	if err != nil {
		return m, fmt.Errorf("node: %w", err)
	}
	m.Node = strings.TrimSpace(string(node))
	return m, db.QueryRow(ctx, "SELECT split_part(current_setting('server_version'), ' ', 1)").Scan(&m.Postgres)
}

// valueIn finds "name : value" in a file of /proc.
func valueIn(path, name string) string {
	file, err := os.Open(path) //nolint:gosec // a fixed path
	if err != nil {
		return "unknown"
	}
	defer func() { _ = file.Close() }()
	for lines := bufio.NewScanner(file); lines.Scan(); {
		if key, value, found := strings.Cut(lines.Text(), ":"); found && strings.TrimSpace(key) == name {
			return strings.TrimSpace(value)
		}
	}
	return "unknown"
}
