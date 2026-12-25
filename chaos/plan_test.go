//go:build unix

package main

import (
	"reflect"
	"testing"
	"time"
)

func TestPlan_TheSeedDecidesEverything(t *testing.T) {
	size := Size{Orders: 500, Duration: time.Minute, Servers: 3, Workers: 6, PayWithin: 10 * time.Second, FaultEvery: time.Second}
	first := NewPlan(1, size)
	if !reflect.DeepEqual(first, NewPlan(1, size)) {
		t.Error("the same seed gave two different plans")
	}
	if reflect.DeepEqual(first.Faults, NewPlan(2, size).Faults) {
		t.Error("two seeds gave the same faults")
	}
	more := size
	more.Orders *= 2
	if !reflect.DeepEqual(first.Faults, NewPlan(1, more).Faults) {
		t.Error("the number of orders changed the faults")
	}

	kinds := map[string]int{}
	for _, f := range first.Faults {
		kinds[f.Kind]++
	}
	for _, kind := range []string{kill, pause, cut, freeze} {
		if kinds[kind] == 0 {
			t.Errorf("no fault of kind %q in %v", kind, kinds)
		}
	}
	until := map[string]time.Duration{}
	for _, f := range first.Faults {
		if f.At < until[f.Target] {
			t.Errorf("%v overlaps the fault before it", f)
		}
		until[f.Target] = f.At + f.For
	}
}
