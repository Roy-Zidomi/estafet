package store

import (
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
)

func replaceFirst(s, old, replacement string) string { return strings.Replace(s, old, replacement, 1) }

// isBrokenConn recognises errors of a connection that was cut while a statement was running.
func isBrokenConn(err error) bool {
	var netErr net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.As(err, &netErr) ||
		strings.Contains(err.Error(), "conn closed")
}
