// Package timer runs the periodic work of a server. Every server runs all loops: the database decides who wins, so
// there is no leader to elect and nothing to fail over.
package timer

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Roy-Zidomi/estafet/server/engine"
)

// Config holds the settings of the loops. Zero values select the defaults.
type Config struct {
	// Interval is the pause between two scans.
	Interval time.Duration
	// BatchSize is the largest number of rows handled per scan.
	BatchSize int
}

// Run executes the loops until ctx ends.
func Run(ctx context.Context, e *engine.Engine, cfg Config, log *slog.Logger) {
	if cfg.Interval <= 0 {
		cfg.Interval = 200 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	loops := map[string]func(context.Context, int) (int, error){
		"due timers":     e.FireTimers,
		"expired leases": e.ReapExpiredLeases,
		"missed starts":  e.FailMissedStarts,
	}
	var wg sync.WaitGroup
	for name, scan := range loops {
		wg.Go(func() { loop(ctx, cfg, log.With("loop", name), scan) })
	}
	wg.Wait()
}

func loop(ctx context.Context, cfg Config, log *slog.Logger, scan func(ctx context.Context, limit int) (int, error)) {
	const longestPause = 5 * time.Second
	pause := cfg.Interval
	for {
		handled, err := scan(ctx, cfg.BatchSize)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			// The rows stay as they are and the next scan finds them again.
			log.WarnContext(ctx, "scan failed", "error", err)
			pause = min(pause*2, longestPause)
		case handled >= cfg.BatchSize:
			pause = 0 // there is probably more
		default:
			pause = cfg.Interval
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause*3/4 + rand.N(pause/2+1)):
		}
		pause = max(pause, cfg.Interval)
	}
}
