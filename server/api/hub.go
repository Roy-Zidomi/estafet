package api

import (
	"slices"
	"sync"
)

// Hub wakes calls that wait for something: a task in a queue, or a run that closes.
//
// It only makes the system faster. Waiting calls also look at the database at a fixed interval, so a wake-up that
// gets lost costs time and nothing else.
type Hub struct {
	mu      sync.Mutex
	waiters map[string][]*waiter // oldest first
}

type waiter struct {
	hub  *Hub
	key  string
	wake chan struct{} // holds at most one wake-up
}

// NewHub creates an empty hub.
func NewHub() *Hub { return &Hub{waiters: map[string][]*waiter{}} }

// subscribe registers a waiter. Subscribe first and look at the database second, so that nothing can happen in between.
func (h *Hub) subscribe(key string) *waiter {
	w := &waiter{hub: h, key: key, wake: make(chan struct{}, 1)}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiters[key] = append(h.waiters[key], w)
	return w
}

// close removes the waiter. A wake-up that it did not use goes to the next one.
func (w *waiter) close() {
	h := w.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiters[w.key] = slices.DeleteFunc(h.waiters[w.key], func(other *waiter) bool { return other == w })
	if len(h.waiters[w.key]) == 0 {
		delete(h.waiters, w.key)
	}
	select {
	case <-w.wake:
		h.wakeOne(w.key)
	default:
	}
}

// WakeOne wakes the waiter that has been waiting longest and is not awake yet.
func (h *Hub) WakeOne(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.wakeOne(key)
}

func (h *Hub) wakeOne(key string) {
	for _, w := range h.waiters[key] {
		select {
		case w.wake <- struct{}{}:
			return
		default: // already awake
		}
	}
}

// WakeAll wakes everyone who waits for the key.
func (h *Hub) WakeAll(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.wakeAll(key)
}

// WakeEverything is used after the subscription to PostgreSQL was interrupted and wake-ups may have been missed.
func (h *Hub) WakeEverything() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for key := range h.waiters {
		h.wakeAll(key)
	}
}

func (h *Hub) wakeAll(key string) {
	for _, w := range h.waiters[key] {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}
