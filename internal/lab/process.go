//go:build unix

package lab

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Process is a program that can be killed and started again.
type Process struct {
	Name string
	Path string
	Args []string
	Env  []string // in addition to the environment of this process
	Log  *os.File
	// Died is called when the program ends although nobody has asked for it.
	Died func(name string, err error)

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
	cmd := exec.Command(p.Path, p.Args...) //nolint:gosec // our own programs
	cmd.Env = append(os.Environ(), p.Env...)
	cmd.Stdout, cmd.Stderr = p.Log, p.Log
	p.started++
	_, _ = fmt.Fprintf(p.Log, "--- %s start %d\n", time.Now().Format(time.RFC3339Nano), p.started)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", p.Name, err)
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
			p.Died(p.Name, err)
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
		return fmt.Errorf("%s did not stop within %s", p.Name, within)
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

// CPU returns how much processor time the running program has used so far. It works on Linux only.
func (p *Process) CPU() (time.Duration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.wanted {
		return 0, fmt.Errorf("%s is not running", p.Name)
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.cmd.Process.Pid))
	if err != nil {
		return 0, err
	}
	// The second field is the name of the program in parentheses, and may contain spaces. See proc_pid_stat(5).
	fields := bytes.Fields(stat[bytes.LastIndexByte(stat, ')')+1:])
	if len(fields) < 13 {
		return 0, errors.New("unknown format of /proc/pid/stat")
	}
	var ticks int64
	for _, field := range fields[11:13] { // utime and stime
		n, err := strconv.ParseInt(string(field), 10, 64)
		if err != nil {
			return 0, err
		}
		ticks += n
	}
	const ticksPerSecond = 100 // the same on every architecture that Go runs on
	return time.Duration(ticks) * time.Second / ticksPerSecond, nil
}
