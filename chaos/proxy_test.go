//go:build unix

package main

import (
	"bufio"
	"errors"
	"net"
	"testing"
	"time"
)

// echo starts a server that sends every line back.
func echo(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				lines := bufio.NewScanner(conn)
				for lines.Scan() {
					_, _ = conn.Write([]byte(lines.Text() + "\n"))
				}
				_ = conn.Close()
			}()
		}
	}()
	return listener.Addr().String()
}

type line struct {
	t      *testing.T
	conn   net.Conn
	reader *bufio.Reader
}

func dial(t *testing.T, p *Proxy) *line {
	t.Helper()
	conn, err := net.Dial("tcp", p.Address())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &line{t: t, conn: conn, reader: bufio.NewReader(conn)}
}

func (l *line) send(text string) {
	l.t.Helper()
	if _, err := l.conn.Write([]byte(text + "\n")); err != nil {
		l.t.Fatal(err)
	}
}

func (l *line) receive(within time.Duration) (string, error) {
	_ = l.conn.SetReadDeadline(time.Now().Add(within))
	return l.reader.ReadString('\n')
}

func newProxy(t *testing.T) *Proxy {
	t.Helper()
	p, err := NewProxy(echo(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestProxy_AFrozenLinkIsSilentAndDeliversLater(t *testing.T) {
	p := newProxy(t)
	old := dial(t, p)
	old.send("before")
	if got, err := old.receive(5 * time.Second); got != "before\n" {
		t.Fatalf("got %q, %v", got, err)
	}
	p.Set(linkFrozen)
	old.send("during")
	fresh := dial(t, p) // a new connection hangs, too
	fresh.send("new")
	for _, l := range []*line{old, fresh} {
		if got, err := l.receive(100 * time.Millisecond); err == nil {
			t.Fatalf("%q got through a frozen link", got)
		}
	}
	p.Set(linkUp)
	if got, err := old.receive(5 * time.Second); got != "during\n" {
		t.Fatalf("got %q, %v", got, err)
	}
	if got, err := fresh.receive(5 * time.Second); got != "new\n" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestProxy_ACutLinkBreaksConnections(t *testing.T) {
	p := newProxy(t)
	old := dial(t, p)
	old.send("before")
	if _, err := old.receive(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	p.Set(linkCut)
	if got, err := old.receive(5 * time.Second); err == nil || isTimeout(err) {
		t.Fatalf("got %q, %v, want a broken connection", got, err)
	}
	// The refusal can be faster than the answer to the dial, so either of the two may fail. Neither may hang.
	conn, err := net.DialTimeout("tcp", p.Address(), 5*time.Second)
	if err == nil {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = conn.Read(make([]byte, 1))
		_ = conn.Close()
	}
	if err == nil || isTimeout(err) {
		t.Fatalf("got %v, want a refused connection", err)
	}
	p.Set(linkUp)
	after := dial(t, p)
	after.send("after")
	if got, err := after.receive(5 * time.Second); got != "after\n" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
