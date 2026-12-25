package api

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Hub wakes calls that wait for something: a task in a queue, or a run that closes.
//
// Work is announced once, after the commit that created it. If somebody waits for it on this server, that is all.
// Otherwise the other servers are told, through PostgreSQL. See ADR 0010.
//
// The hub only makes the system faster. Waiting calls also look at the database at a fixed interval, so a message that
// gets lost costs time and nothing else.
type Hub struct {
	mu      sync.Mutex
	waiters map[string][]*waiter // oldest first
	outbox  map[string]struct{}  // keys that other servers have to know about
	mail    chan struct{}        // holds a value while there is something in the outbox
}

type waiter struct {
	hub  *Hub
	key  string
	wake chan struct{} // holds at most one wake-up
}

// NewHub creates an empty hub.
func NewHub() *Hub {
	return &Hub{waiters: map[string][]*waiter{}, outbox: map[string]struct{}{}, mail: make(chan struct{}, 1)}
}

// isForAll tells whether everybody who waits for the key has to know. A task is for one worker, but everybody who waits
// for a run wants its result.
func isForAll(key string) bool { return strings.HasPrefix(key, "run:") }

// Announce says that this server has committed something for the key.
func (h *Hub) Announce(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if isForAll(key) {
		h.wakeAll(key)
		h.tellOthers(key)
		return
	}
	h.handOver(key)
}

// Receive says that some server had something for the key and nobody to give it to.
func (h *Hub) Receive(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if isForAll(key) {
		h.wakeAll(key)
	} else {
		h.wakeOne(key)
	}
}

// WakeEverything is used after the subscription to PostgreSQL was interrupted and messages may have been missed.
func (h *Hub) WakeEverything() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for key := range h.waiters {
		h.wakeAll(key)
	}
}

// Broadcast sends what the other servers have to know, until ctx ends. What comes up while one message is on its way
// goes into the next one, so a busy server sends a few long messages instead of many short ones.
func (h *Hub) Broadcast(ctx context.Context, send func(ctx context.Context, keys []string) error, log *slog.Logger) {
	const timeout = 5 * time.Second
	for {
		select {
		case <-h.mail:
		case <-ctx.Done():
			// This server has nobody left who could take over its last tasks.
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			if keys := h.takeOutbox(); len(keys) > 0 {
				_ = send(last, keys)
			}
			return
		}
		sendCtx, cancel := context.WithTimeout(ctx, timeout)
		err := send(sendCtx, h.takeOutbox())
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("could not wake the other servers, their polls will look on their own", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (h *Hub) tellOthers(key string) {
	h.outbox[key] = struct{}{}
	select {
	case h.mail <- struct{}{}:
	default:
	}
}

func (h *Hub) takeOutbox() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	keys := slices.Collect(maps.Keys(h.outbox))
	clear(h.outbox)
	return keys
}

// handOver finds one waiter for a task: here or, if nobody waits here, on another server.
func (h *Hub) handOver(key string) {
	if !h.wakeOne(key) {
		h.tellOthers(key)
	}
}

// wakeOne wakes the waiter that has been waiting longest and is not awake yet. It returns false if there is none.
func (h *Hub) wakeOne(key string) bool {
	for _, w := range h.waiters[key] {
		select {
		case w.wake <- struct{}{}:
			return true
		default: // already awake
		}
	}
	return false
}

func (h *Hub) wakeAll(key string) {
	for _, w := range h.waiters[key] {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// subscribe registers a waiter. Subscribe first and look at the database second, so that nothing can happen in between.
func (h *Hub) subscribe(key string) *waiter {
	w := &waiter{hub: h, key: key, wake: make(chan struct{}, 1)}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiters[key] = append(h.waiters[key], w)
	return w
}

// leave removes the waiter. woken means that it was woken and has not looked since then, and found that it leaves with
// what it was waiting for.
func (w *waiter) leave(woken, found bool) {
	h := w.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiters[w.key] = slices.DeleteFunc(h.waiters[w.key], func(other *waiter) bool { return other == w })
	if len(h.waiters[w.key]) == 0 {
		delete(h.waiters, w.key)
	}
	if isForAll(w.key) {
		return
	}
	select {
	case <-w.wake:
		woken = true
	default:
	}
	switch {
	case found:
		// Where there was one task there may be more, for example retries, which nobody announces. If there are none, the
		// next waiter finds nothing and the chain ends.
		h.wakeOne(w.key)
	case woken:
		h.handOver(w.key)
	}
}
