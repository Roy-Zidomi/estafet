//go:build unix

package main

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Process is a program that can be killed and started again.
type Process struct {
	name string
	path string
	args []string
	env  []string
	log  *os.File
	// Called when it ends although nobody has asked for it.
	died func(name string, err error)

	mu      sync.Mutex
	cmd     *exec.Cmd
	exited  chan struct{} // closed when cmd has ended
	result  error
	wanted  bool // it is supposed to run
	started int
}

// Start runs the program. It does nothing if it is running.
func (p *Process) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.wanted {
		return nil
	}
	cmd := exec.Command(p.path, p.args...) //nolint:gosec // our own programs
	cmd.Env = append(os.Environ(), p.env...)
	cmd.Stdout, cmd.Stderr = p.log, p.log
	p.started++
	_, _ = fmt.Fprintf(p.log, "--- %s start %d\n", time.Now().Format(time.RFC3339Nano), p.started)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", p.name, err)
	}
	exited := make(chan struct{})
	p.cmd, p.exited, p.wanted = cmd, exited, true
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		unexpected := p.wanted && p.cmd == cmd
		p.result = err
		if unexpected {
			p.wanted = false
		}
		p.mu.Unlock()
		close(exited)
		if unexpected {
			p.died(p.name, err)
		}
	}()
	return nil
}

// Kill ends the program with SIGKILL and waits until it is gone.
func (p *Process) Kill() { _ = p.end(syscall.SIGKILL, time.Minute) }

// Stop asks the program to end, and returns an error if it does not end by itself or reports a failure.
func (p *Process) Stop(within time.Duration) error { return p.end(syscall.SIGTERM, within) }

func (p *Process) end(signal syscall.Signal, within time.Duration) error {
	p.mu.Lock()
	if !p.wanted {
		p.mu.Unlock()
		return nil
	}
	p.wanted = false
	cmd, exited := p.cmd, p.exited
	p.mu.Unlock()
	_ = cmd.Process.Signal(signal)
	select {
	case <-exited:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.result
	case <-time.After(within):
		_ = cmd.Process.Kill()
		<-exited
		return fmt.Errorf("%s did not stop within %s", p.name, within)
	}
}

// Pause freezes the program. For the program, no time passes until Resume.
func (p *Process) Pause() { p.signal(syscall.SIGSTOP) }

// Resume lets a paused program go on.
func (p *Process) Resume() { p.signal(syscall.SIGCONT) }

func (p *Process) signal(signal syscall.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.wanted {
		_ = p.cmd.Process.Signal(signal)
	}
}
