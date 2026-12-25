//go:build unix

// Command chaos sells bus tickets while it kills processes, cuts the network and restarts PostgreSQL. Afterwards it checks
// that nothing was lost and that nothing happened twice.
//
//	go run ./chaos -seed 1 -orders 5000
//
// It needs bin/estafet, the built SDK (make build) and Docker. The results are described in docs/CHAOS.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Roy-Zidomi/estafet/chaos/check"
)

func main() { os.Exit(command()) }

// command returns 0 if every promise was kept, 1 if not, and 2 if the run could not be finished.
func command() int {
	seed := flag.Uint64("seed", 1, "decides what the customers do and what breaks when")
	var size Size
	flag.IntVar(&size.Orders, "orders", 5000, "number of orders")
	flag.DurationVar(&size.Duration, "duration", 2*time.Minute, "how long tickets are sold and things break")
	flag.IntVar(&size.Servers, "servers", 3, "number of servers")
	flag.IntVar(&size.Workers, "workers", 6, "number of workers")
	flag.DurationVar(&size.PayWithin, "pay-within", 10*time.Second, "how long an order may stay unpaid")
	flag.DurationVar(&size.FaultEvery, "fault-every", time.Second, "average time between two faults")
	patience := flag.Duration("patience", 2*time.Minute, "how long the last runs may take after everything works again")
	out := flag.String("out", "chaos/out", "folder for logs and results")
	show := flag.Bool("plan", false, "only print the faults of this seed")
	flag.Parse()

	plan := NewPlan(*seed, size)
	if *show {
		for _, f := range plan.Faults {
			fmt.Println(f)
		}
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	result, err := run(ctx, plan, size, *patience, filepath.Join(*out, fmt.Sprintf("seed-%d", *seed)))
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		return 2
	}
	fmt.Print(result)
	if !result.OK() {
		return 1
	}
	return 0
}

// Result is what a run has shown.
type Result struct {
	Seed         uint64         `json:"seed"`
	Orders       int            `json:"orders"`
	SaleSeconds  float64        `json:"saleSeconds"`
	TotalSeconds float64        `json:"totalSeconds"`
	Faults       map[string]int `json:"faults"`
	LateReports  float64        `json:"lateReports"`
	// Everything that went wrong with the programs themselves, for example one that ended on its own.
	Problems []string      `json:"problems"`
	Check    *check.Report `json:"check"`
}

// OK reports whether every promise was kept.
func (r *Result) OK() bool { return len(r.Problems) == 0 && r.Check.ViolationCount == 0 }

func (r *Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d: %d orders in %.0f s, everything finished after %.0f s\n", r.Seed, r.Orders, r.SaleSeconds, r.TotalSeconds)
	names := make([]string, 0, len(r.Faults))
	total := 0
	for name, n := range r.Faults {
		names = append(names, fmt.Sprintf("%s %d", name, n))
		total += n
	}
	sort.Strings(names)
	fmt.Fprintf(&b, "  %-12s %d: %s\n", "faults", total, strings.Join(names, ", "))
	fmt.Fprintf(&b, "  %-12s %.0f late results were turned away\n", "fencing", r.LateReports)
	b.WriteString(r.Check.String())
	for _, p := range r.Problems {
		fmt.Fprintf(&b, "    problem: %s\n", p)
	}
	return b.String()
}

func run(ctx context.Context, plan Plan, size Size, patience time.Duration, dir string) (*Result, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	// The services read their old logs when they start.
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	if err := writeJSON(filepath.Join(dir, "plan.json"), plan); err != nil {
		return nil, err
	}
	world, err := NewWorld(ctx, size, plan.Seed, dir)
	if err != nil {
		return nil, err
	}
	defer world.Close()

	accepted, err := os.Create(filepath.Join(dir, check.OrdersFile)) //nolint:gosec // chosen by the user of this tool
	if err != nil {
		return nil, err
	}
	defer func() { _ = accepted.Close() }()
	servers, err := connect(world.addresses)
	if err != nil {
		return nil, err
	}
	customers := &Customers{
		shop: world.shop, services: world.services, servers: servers, payIn: size.PayWithin, accepted: accepted,
	}

	start := time.Now()
	world.started = start
	var all sync.WaitGroup
	var mu sync.Mutex
	var failed error
	for _, o := range plan.Orders {
		all.Go(func() {
			if err := customers.Play(ctx, start, o); err != nil {
				mu.Lock()
				defer mu.Unlock()
				failed = errors.Join(failed, err)
			}
		})
	}
	world.Break(ctx, start, plan.Faults)
	all.Wait()
	sale := time.Since(start)
	world.logf("all customers are done")
	if failed != nil {
		return nil, fmt.Errorf("customers: %w", failed)
	}
	db, err := world.WaitUntilQuiet(ctx, patience)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close(context.WithoutCancel(ctx)) }()
	total := time.Since(start)
	world.logf("all runs have ended")
	world.Stop()

	report, err := check.Run(ctx, db, dir)
	if err != nil {
		return nil, fmt.Errorf("check: %w", err)
	}
	result := &Result{
		Seed: plan.Seed, Orders: len(plan.Orders), SaleSeconds: sale.Seconds(), TotalSeconds: total.Seconds(),
		Faults: world.faults, LateReports: world.lateReports, Problems: world.problems, Check: report,
	}
	return result, writeJSON(filepath.Join(dir, "result.json"), result)
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}
