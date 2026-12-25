//go:build !failpoint

// Package failpoint lets tests kill the process at a named point. In a normal build it does nothing.
package failpoint

// Hit marks a point where a test build can kill the process.
func Hit(string) {}
