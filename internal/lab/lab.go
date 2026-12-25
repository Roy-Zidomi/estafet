//go:build unix

// Package lab starts real processes and a real PostgreSQL server for the chaos runs and the benchmarks.
package lab

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"time"
)

// Migrate creates the tables of Estafet with the binary under test.
func Migrate(ctx context.Context, binary, address string) error {
	cmd := exec.CommandContext(ctx, binary, "migrate") //nolint:gosec // chosen by the user of the tool
	cmd.Env = append(os.Environ(), "ESTAFET_DATABASE_URL="+DatabaseURL(address))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("migrate: %w\n%s", err, out)
	}
	return nil
}

// WaitForOK waits until a URL answers with status 200.
func WaitForOK(ctx context.Context, url string, patience time.Duration) error {
	ctx, stop := context.WithTimeout(ctx, patience)
	defer stop()
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
		if err != nil {
			return err
		}
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s does not answer: %w", url, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// FreePorts finds addresses below the range that the system uses for outgoing connections. Otherwise somebody could take
// the port of a server while it is down.
func FreePorts(n int) ([]string, error) {
	var addresses []string
	for port := 20_000 + os.Getpid()%50*200; len(addresses) < n && port < 32_000; port++ {
		address := fmt.Sprintf("127.0.0.1:%d", port)
		listener, err := net.Listen("tcp", address)
		if err != nil {
			continue
		}
		_ = listener.Close()
		addresses = append(addresses, address)
	}
	if len(addresses) < n {
		return nil, errors.New("no free ports")
	}
	return addresses, nil
}
