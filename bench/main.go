//go:build unix

// Command bench measures how many workflows Estafet finishes per second, and how long one takes.
//
//	go run ./bench
//
// Every workflow has five activities in a row that have nothing to do, so what is measured is the work of Estafet and
// PostgreSQL. All parts run on this machine, with real workers and a PostgreSQL that waits for the disk. The command
// needs bin/estafet, the built SDK (make build) and Docker. The results are described in docs/BENCHMARK.md.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() { os.Exit(command()) }

func command() int {
	var size Size
	flag.StringVar(&size.Binary, "binary", "bin/estafet", "the server to measure")
	flag.IntVar(&size.Servers, "servers", 3, "number of servers")
	flag.IntVar(&size.Workers, "workers", 6, "number of worker processes")
	flag.BoolVar(&size.Statements, "statements", false, "also show what the database executes")
	rates := flag.String("rates", "25,50,100", "measure with so many new workflows per second")
	open := flag.String("open", "100", "measure with so many workflows open at any time")
	warmup := flag.Duration("warmup", 3*time.Second, "how long each load runs before the measurement")
	duration := flag.Duration("duration", 15*time.Second, "how long each measurement takes")
	repeat := flag.Int("repeat", 1, "how often to measure everything; the medians are shown")
	out := flag.String("out", "bench/out", "folder for logs and results")
	label := flag.String("label", "run", "name of the result file")
	flag.Parse()

	loads, err := parseLoads(*rates, *open)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	result, err := run(ctx, size, loads, *warmup, *duration, *repeat, filepath.Join(*out, *label))
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		return 1
	}
	fmt.Print(result)
	return 0
}

func parseLoads(rates, open string) ([]Load, error) {
	var loads []Load
	for _, list := range []struct {
		text string
		load func(n int) Load
	}{
		{rates, func(n int) Load { return Load{Rate: n} }},
		{open, func(n int) Load { return Load{Open: n} }},
	} {
		for text := range strings.SplitSeq(list.text, ",") {
			if text == "" {
				continue
			}
			n, err := strconv.Atoi(text)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%q is not a load", text)
			}
			loads = append(loads, list.load(n))
		}
	}
	return loads, nil
}

// Result is what the command prints and stores.
type Result struct {
	Machine      Machine       `json:"machine"`
	Size         Size          `json:"size"`
	Repeat       int           `json:"repeat"`
	Measurements []Measurement `json:"measurements"` // medians
	All          []Measurement `json:"all"`
}

func run(ctx context.Context, size Size, loads []Load, warmup, duration time.Duration, repeat int, dir string) (*Result, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	world, err := NewWorld(ctx, size, dir)
	if err != nil {
		return nil, err
	}
	defer world.Close()
	result := &Result{Size: size, Repeat: repeat}
	if result.Machine, err = describeMachine(ctx, world.db); err != nil {
		return nil, err
	}
	// The first workflows are slow, because everything has to be compiled and connected.
	if _, err := world.Measure(ctx, Load{Open: 50}, 3*time.Second, time.Second); err != nil {
		return nil, fmt.Errorf("warm-up: %w", err)
	}
	byLoad := make([][]Measurement, len(loads))
	for range repeat {
		for i, load := range loads {
			m, err := world.Measure(ctx, load, warmup, duration)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", load, err)
			}
			fmt.Fprintln(os.Stderr, m)
			byLoad[i] = append(byLoad[i], m)
			result.All = append(result.All, m)
		}
	}
	for _, all := range byLoad {
		result.Measurements = append(result.Measurements, medians(all))
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return nil, err
	}
	return result, os.WriteFile(filepath.Join(dir, "result.json"), append(data, '\n'), 0o600)
}

func (r *Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s, %d servers, %d workers, medians of %d\n\n",
		r.Machine, r.Size.Binary, r.Size.Servers, r.Size.Workers, r.Repeat)
	fmt.Fprintf(&b, "%-16s %10s %8s %8s %8s %11s %9s   %s\n",
		"load", "finished/s", "p50", "p95", "p99", "one commit", "commits/s", "cores: database, servers, workers")
	for _, m := range r.Measurements {
		fmt.Fprintf(&b, "%-16s %10.1f %5.0f ms %5.0f ms %5.0f ms %8.1f ms %9.0f   %.1f, %.1f, %.1f\n",
			m.Load, m.PerSecond, m.P50, m.P95, m.P99, m.Commit, m.Commits, m.Cores.Database, m.Cores.Servers, m.Cores.Workers)
	}
	b.WriteString("\nWhat the database sessions are busy with, average number of sessions:\n")
	for _, m := range r.Measurements {
		fmt.Fprintf(&b, "%-16s %s\n", m.Load, m.sessions())
	}
	if r.Size.Statements {
		last := r.All[len(r.All)-1]
		fmt.Fprintf(&b, "\nStatements with %s, calls and milliseconds per finished workflow:\n", last.Load)
		for _, s := range last.Statements {
			fmt.Fprintf(&b, "%8.1f %8.2f ms  %s\n", s.Calls, s.Milliseconds, s.Text)
		}
	}
	return b.String()
}

// medians takes the median of each number separately.
func medians(all []Measurement) Measurement {
	of := func(value func(Measurement) float64) float64 {
		values := make([]float64, len(all))
		for i, m := range all {
			values[i] = value(m)
		}
		return median(values)
	}
	m := Measurement{
		Load:      all[0].Load,
		Commit:    of(func(m Measurement) float64 { return m.Commit }),
		PerSecond: of(func(m Measurement) float64 { return m.PerSecond }),
		P50:       of(func(m Measurement) float64 { return m.P50 }),
		P95:       of(func(m Measurement) float64 { return m.P95 }),
		P99:       of(func(m Measurement) float64 { return m.P99 }),
		Commits:   of(func(m Measurement) float64 { return m.Commits }),
		Cores: Cores{
			Database: of(func(m Measurement) float64 { return m.Cores.Database }),
			Servers:  of(func(m Measurement) float64 { return m.Cores.Servers }),
			Workers:  of(func(m Measurement) float64 { return m.Cores.Workers }),
			Client:   of(func(m Measurement) float64 { return m.Cores.Client }),
		},
		Sessions: map[string]float64{},
	}
	for _, one := range all {
		m.Finished += one.Finished
		for name := range one.Sessions {
			m.Sessions[name] = of(func(m Measurement) float64 { return m.Sessions[name] })
		}
	}
	return m
}

func median(values []float64) float64 {
	slices.Sort(values)
	middle := len(values) / 2
	if len(values)%2 == 0 {
		return (values[middle-1] + values[middle]) / 2
	}
	return values[middle]
}
