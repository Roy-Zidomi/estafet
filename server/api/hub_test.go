package api

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func (w *waiter) awake() bool { return len(w.wake) > 0 }

func (h *Hub) wantOutbox(t *testing.T, keys ...string) {
	t.Helper()
	got := h.takeOutbox()
	slices.Sort(got)
	if !slices.Equal(got, keys) {
		t.Fatalf("other servers are told about %q, want %q", got, keys)
	}
}

func TestHub_ATaskGoesToOneWaiterOfThisServer(t *testing.T) {
	h := NewHub()
	first, second, other := h.subscribe("activity:q"), h.subscribe("activity:q"), h.subscribe("workflow:q")
	h.Announce("activity:q")
	if !first.awake() || second.awake() || other.awake() {
		t.Fatal("want exactly the oldest waiter of the queue to be awake")
	}
	h.wantOutbox(t)

	h.Announce("activity:q")
	if !second.awake() {
		t.Fatal("the second task did not wake the second waiter")
	}
	h.wantOutbox(t)

	h.Announce("activity:q") // nobody is left here
	h.wantOutbox(t, "activity:q")
}

func TestHub_EverybodyLearnsThatARunHasEnded(t *testing.T) {
	h := NewHub()
	first, second := h.subscribe("run:1"), h.subscribe("run:1")
	h.Announce("run:1")
	if !first.awake() || !second.awake() {
		t.Fatal("somebody was not woken")
	}
	h.wantOutbox(t, "run:1")
	first.leave(true, true)
	second.leave(false, false)
	h.wantOutbox(t)
}

func TestHub_AMessageFromAnotherServerIsNotPassedOn(t *testing.T) {
	h := NewHub()
	h.Receive("activity:q") // nobody waits here
	h.wantOutbox(t)
	w := h.subscribe("activity:q")
	h.Receive("activity:q")
	if !w.awake() {
		t.Fatal("the waiter was not woken")
	}
	h.wantOutbox(t)
}

func TestHub_AWaiterThatLeavesPassesItsTaskOn(t *testing.T) {
	for name, woken := range map[string]bool{"before it noticed": false, "after it woke up": true} {
		t.Run(name, func(t *testing.T) {
			h := NewHub()
			first, second := h.subscribe("activity:q"), h.subscribe("activity:q")
			h.Announce("activity:q")
			if woken {
				<-first.wake
			}
			first.leave(woken, false)
			if !second.awake() {
				t.Fatal("the next waiter of this server was not woken")
			}
			h.wantOutbox(t)
			second.leave(false, false)
			h.wantOutbox(t, "activity:q") // nobody is left here
		})
	}
}

func TestHub_AWaiterThatWasNotNeededLeavesSilently(t *testing.T) {
	h := NewHub()
	first, second := h.subscribe("activity:q"), h.subscribe("activity:q")
	first.leave(false, false)
	if second.awake() {
		t.Fatal("there was nothing to pass on")
	}
	h.wantOutbox(t)
}

func TestHub_WhoFindsATaskWakesTheNext(t *testing.T) {
	h := NewHub()
	first, second := h.subscribe("activity:q"), h.subscribe("activity:q")
	first.leave(false, true)
	if !second.awake() {
		t.Fatal("there may be more tasks, but nobody looks")
	}
	second.leave(true, true)
	h.wantOutbox(t) // this chain never leaves the server, or it would go around for ever
}

func TestHub_BroadcastCollectsWhileAMessageIsOnItsWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHub()
		ctx, stop := context.WithCancel(t.Context())
		var sent [][]string
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.Broadcast(ctx, func(_ context.Context, keys []string) error {
				time.Sleep(10 * time.Millisecond)
				slices.Sort(keys)
				sent = append(sent, keys)
				if len(sent) == 2 {
					return errors.New("the database is down")
				}
				return nil
			}, slog.New(slog.DiscardHandler))
		}()
		h.Announce("activity:a")
		synctest.Wait() // the first message is on its way
		for range 3 {
			h.Announce("activity:b")
			h.Announce("run:1")
		}
		time.Sleep(5 * time.Second) // the second message fails, and the loop goes on
		h.Announce("activity:c")
		time.Sleep(time.Second)
		// What is announced at the very end still goes out.
		h.mu.Lock()
		h.outbox["activity:d"] = struct{}{}
		h.mu.Unlock()
		stop()
		<-done
		want := [][]string{{"activity:a"}, {"activity:b", "run:1"}, {"activity:c"}, {"activity:d"}}
		if !slices.EqualFunc(sent, want, slices.Equal) {
			t.Fatalf("sent %q, want %q", sent, want)
		}
	})
}

func TestWaiting_ACallThatFailsAfterItWasWokenPassesTheTaskOn(t *testing.T) {
	h := NewHub()
	w := waiting{hub: h, interval: time.Hour}
	failure := errors.New("the database is down")
	looks := 0
	err := w.until(t.Context(), "activity:q", time.Hour, func() (bool, error) {
		if looks++; looks == 1 {
			h.Announce("activity:q")
			return false, nil
		}
		return false, failure
	})
	if !errors.Is(err, failure) || looks != 2 {
		t.Fatalf("got %v after %d looks", err, looks)
	}
	h.wantOutbox(t, "activity:q")
}
