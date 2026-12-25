//go:build unix

package main

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"
)

// Plan is everything that the seed decides: what the customers do, and what breaks when. The same seed gives the same
// plan. What happens then also depends on timing, so two runs with the same seed are similar and not equal.
type Plan struct {
	Seed   uint64  `json:"seed"`
	Orders []Order `json:"orders"`
	Faults []Fault `json:"faults"`
}

// Order is what one customer does. All times are counted from the moment before.
type Order struct {
	Number string        `json:"number"`
	At     time.Duration `json:"at"`
	// When the customer pays, counted from the order. More than one entry: the customer pays again.
	Pay []time.Duration `json:"pay,omitempty"`
	// When the customer cancels, counted from the order. Zero means never.
	Cancel time.Duration `json:"cancel,omitempty"`
	// Instructions for the services.
	Behaviour map[string]string `json:"behaviour,omitempty"`
}

// Fault is something that breaks for a while.
type Fault struct {
	At     time.Duration `json:"at"`
	Kind   string        `json:"kind"`
	Target string        `json:"target"`
	For    time.Duration `json:"for"`
}

func (f Fault) String() string {
	return fmt.Sprintf("%6.1fs  %-8s %-10s for %.1fs", f.At.Seconds(), f.Kind, f.Target, f.For.Seconds())
}

// Kinds of faults.
const (
	kill    = "kill"    // SIGKILL, and a new process later
	pause   = "pause"   // SIGSTOP and SIGCONT: the process does not notice that time has passed
	cut     = "cut"     // connections break, new ones are refused
	freeze  = "freeze"  // nothing gets through, and nobody is told
	restart = "restart" // PostgreSQL only: an orderly shutdown
)

// Size is how big a run is.
type Size struct {
	Orders   int
	Duration time.Duration // of the sale, and of the faults
	Servers  int
	Workers  int
	// How long an order may stay unpaid.
	PayWithin time.Duration
	// Average time between two faults.
	FaultEvery time.Duration
}

// NewPlan makes all decisions.
func NewPlan(seed uint64, size Size) Plan {
	// Two independent sources, so that a different number of orders does not change the faults.
	customers := rand.New(rand.NewPCG(seed, 1))
	trouble := rand.New(rand.NewPCG(seed, 2))
	return Plan{Seed: seed, Orders: planOrders(customers, seed, size), Faults: planFaults(trouble, size)}
}

func planOrders(r *rand.Rand, seed uint64, size Size) []Order {
	between := func(low, high time.Duration) time.Duration { return low + time.Duration(r.Int64N(int64(high-low)+1)) }
	limit := size.PayWithin
	orders := make([]Order, size.Orders)
	for i := range orders {
		o := Order{Number: fmt.Sprintf("S%d-%05d", seed, i+1), At: between(0, size.Duration)}
		switch dice := r.Float64(); {
		case dice < 0.70: // pays at once
			o.Pay = []time.Duration{between(0, limit/3)}
		case dice < 0.78: // never pays
		case dice < 0.86: // pays in the very last moment, or just too late
			o.Pay = []time.Duration{limit - time.Second + between(0, 2*time.Second)}
		case dice < 0.91: // pays much too late
			o.Pay = []time.Duration{limit + between(2*time.Second, 5*time.Second)}
		case dice < 0.95: // pays twice
			first := between(0, limit/3)
			o.Pay = []time.Duration{first, first + between(0, 3*time.Second)}
		default: // changes their mind, before or after the payment
			o.Pay = []time.Duration{between(0, limit/3)}
			o.Cancel = between(time.Millisecond, limit/2)
		}
		o.Behaviour = map[string]string{}
		if r.Float64() < 0.05 {
			o.Behaviour["tiket"] = "ditolak"
		}
		if r.Float64() < 0.05 {
			o.Behaviour["whatsapp"] = "mati"
		}
		if r.Float64() < 0.05 {
			o.Behaviour["webhook"] = "ganda"
		}
		orders[i] = o
	}
	slices.SortFunc(orders, func(a, b Order) int { return int(a.At - b.At) })
	return orders
}

func planFaults(r *rand.Rand, size Size) []Fault {
	type choice struct {
		weight    float64
		kind      string
		target    string // with a %d for the number
		of        int
		low, high time.Duration
	}
	choices := []choice{
		{6, kill, "worker-%d", size.Workers, 200 * time.Millisecond, 3 * time.Second},
		// Longer than the time limit of the activities: the worker comes back and reports results that nobody wants.
		{4, pause, "worker-%d", size.Workers, 2 * time.Second, 9 * time.Second},
		{4, freeze, "worker-%d", size.Workers, 2 * time.Second, 9 * time.Second},
		{2, cut, "worker-%d", size.Workers, 200 * time.Millisecond, 5 * time.Second},
		{5, kill, "server-%d", size.Servers, 200 * time.Millisecond, 3 * time.Second},
		{2, pause, "server-%d", size.Servers, time.Second, 6 * time.Second},
		// For a server, the network is its connection to PostgreSQL.
		{2, freeze, "server-%d", size.Servers, time.Second, 6 * time.Second},
		{2, cut, "server-%d", size.Servers, 200 * time.Millisecond, 3 * time.Second},
		{1, kill, "postgres", 1, 200 * time.Millisecond, 2 * time.Second},
		{1, restart, "postgres", 1, 200 * time.Millisecond, 2 * time.Second},
		{1.5, kill, "shop", 1, 200 * time.Millisecond, 2 * time.Second},
		{1.5, kill, "services", 1, 200 * time.Millisecond, 2 * time.Second},
	}
	var total float64
	for _, c := range choices {
		total += c.weight
	}
	var faults []Fault
	busy := map[string]time.Duration{} // until when a target is broken
	for at := 2 * time.Second; ; {
		at += time.Duration(r.ExpFloat64() * float64(size.FaultEvery))
		if at > size.Duration {
			return faults
		}
		dice := r.Float64() * total
		var c choice
		for _, c = range choices {
			if dice -= c.weight; dice < 0 {
				break
			}
		}
		target := c.target
		if c.of > 1 || c.target != "postgres" && c.target != "shop" && c.target != "services" {
			target = fmt.Sprintf(c.target, r.IntN(c.of))
		}
		length := c.low + time.Duration(r.Int64N(int64(c.high-c.low)+1))
		if at < busy[target] {
			continue // it is broken already
		}
		// A little time to recover. PostgreSQL needs more, because everybody waits for it.
		busy[target] = at + length + time.Second
		if target == "postgres" {
			busy[target] += 10 * time.Second
		}
		faults = append(faults, Fault{At: at, Kind: c.kind, Target: target, For: length})
	}
}
