//go:build failpoint

// Package failpoint lets tests kill the process at a named point. This is the test build.
package failpoint

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
)

// ESTAFET_FAILPOINT has the form "name" or "name#n". The process kills itself with SIGKILL when the point is
// reached for the n-th time, so no deferred function and no clean-up code runs.
var (
	target, after = parse(os.Getenv("ESTAFET_FAILPOINT"))
	hits          atomic.Int64
)

func parse(value string) (string, int64) {
	name, count, found := strings.Cut(value, "#")
	if !found {
		return name, 1
	}
	n, err := strconv.ParseInt(count, 10, 64)
	if err != nil {
		panic("ESTAFET_FAILPOINT: " + err.Error())
	}
	return name, n
}

// Hit kills the process if ESTAFET_FAILPOINT names this point.
func Hit(name string) {
	if name != target || hits.Add(1) != after {
		return
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {} // never continue past the point
}
