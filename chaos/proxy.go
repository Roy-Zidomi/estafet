//go:build unix

package main

import (
	"errors"
	"io"
	"net"
	"sync"
)

// Proxy forwards TCP connections to one target. The network can be cut here.
type Proxy struct {
	listener net.Listener

	mu     sync.Mutex
	target string
	state  linkState
	// closed is closed whenever the state changes, so that everybody who waits looks again.
	changed chan struct{}
	conns   map[net.Conn]struct{}
}

type linkState int

const (
	linkUp linkState = iota
	// Connections break, and new ones are refused.
	linkCut
	// Nothing gets through, and nobody is told. What was on its way arrives when the link is up again, as with TCP.
	linkFrozen
)

// NewProxy listens on a free port of this machine.
func NewProxy(target string) (*Proxy, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{listener: listener, target: target, changed: make(chan struct{}), conns: map[net.Conn]struct{}{}}
	go p.accept()
	return p, nil
}

// Address is where clients connect to.
func (p *Proxy) Address() string { return p.listener.Addr().String() }

// SetTarget is used when the target has moved. Existing connections are not affected.
func (p *Proxy) SetTarget(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = target
}

// Set changes the state of the link.
func (p *Proxy) Set(state linkState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = state
	close(p.changed)
	p.changed = make(chan struct{})
	if state == linkCut {
		for conn := range p.conns {
			reset(conn)
		}
	}
}

// Close stops the proxy and breaks its connections.
func (p *Proxy) Close() {
	_ = p.listener.Close()
	p.Set(linkCut)
}

func (p *Proxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.serve(client)
	}
}

func (p *Proxy) serve(client net.Conn) {
	if !p.track(client) {
		return
	}
	defer p.release(client)
	if !p.wait() {
		return
	}
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	server, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	if !p.track(server) {
		return
	}
	defer p.release(server)

	var both sync.WaitGroup
	both.Go(func() { p.copy(server, client) })
	both.Go(func() { p.copy(client, server) })
	both.Wait()
}

// copy forwards one direction. While the link is frozen it keeps what it has read.
func (p *Proxy) copy(to, from net.Conn) {
	buffer := make([]byte, 32<<10)
	for {
		n, err := from.Read(buffer)
		if n > 0 {
			if !p.wait() {
				break
			}
			if _, err := to.Write(buffer[:n]); err != nil {
				break
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && p.wait() {
				if tcp, ok := to.(*net.TCPConn); ok {
					_ = tcp.CloseWrite()
					return
				}
			}
			break
		}
	}
	reset(to)
	reset(from)
}

// wait blocks while the link is frozen. It returns false if the link is cut.
func (p *Proxy) wait() bool {
	for {
		p.mu.Lock()
		state, changed := p.state, p.changed
		p.mu.Unlock()
		if state != linkFrozen {
			return state == linkUp
		}
		<-changed
	}
}

// track remembers a connection, so that it can be broken. It returns false if the link is cut already.
func (p *Proxy) track(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == linkCut {
		reset(conn)
		return false
	}
	p.conns[conn] = struct{}{}
	return true
}

func (p *Proxy) release(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, conn)
	_ = conn.Close()
}

// reset closes a connection in a way that the other side notices as an error.
func reset(conn net.Conn) {
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = conn.Close()
}
