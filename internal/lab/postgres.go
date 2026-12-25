//go:build unix

package lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Postgres is a real PostgreSQL server that can be killed. It waits for the disk in every commit, as in production.
type Postgres struct {
	container *postgres.PostgresContainer
	docker    *testcontainers.DockerClient
}

const image = "postgres:18-alpine"

// StartPostgres starts an empty server in a container. The settings have the form "name=value".
func StartPostgres(ctx context.Context, settings ...string) (*Postgres, error) {
	// This replaces the command of testcontainers, which switches fsync off to make tests faster.
	command := []string{"postgres", "-c", "max_connections=200"}
	for _, setting := range settings {
		command = append(command, "-c", setting)
	}
	container, err := postgres.Run(ctx, image,
		postgres.WithUsername("estafet"), postgres.WithPassword("estafet"), postgres.WithDatabase("estafet"),
		testcontainers.WithCmd(command...),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start PostgreSQL: %w", err)
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	p := &Postgres{container: container, docker: docker}
	if err := p.checkDurable(ctx); err != nil {
		return nil, errors.Join(err, p.Remove())
	}
	return p, nil
}

// checkDurable makes sure that a commit waits for the disk. Without that, neither the chaos runs nor the benchmarks would
// mean much.
func (p *Postgres) checkDurable(ctx context.Context) error {
	conn, err := p.Connect(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	for _, setting := range []string{"fsync", "synchronous_commit", "full_page_writes"} {
		var value string
		if err := conn.QueryRow(ctx, "SELECT current_setting($1)", setting).Scan(&value); err != nil {
			return err
		}
		if value != "on" {
			return fmt.Errorf("PostgreSQL runs with %s=%s", setting, value)
		}
	}
	return nil
}

// Address is where the server listens. It can change with every start.
//
// This is the address of the container itself, if it can be reached: on Linux, and from another container. The port that
// Docker forwards works everywhere, but with Docker Desktop it adds a millisecond to every round trip.
func (p *Postgres) Address(ctx context.Context) (string, error) {
	if ip, err := p.container.ContainerIP(ctx); err == nil && ip != "" {
		direct := net.JoinHostPort(ip, "5432")
		conn, err := net.DialTimeout("tcp", direct, time.Second)
		if err == nil {
			_ = conn.Close()
		}
		if err == nil || errors.Is(err, syscall.ECONNREFUSED) { // refused: the server is still starting
			return direct, nil
		}
	}
	host, err := p.container.Host(ctx)
	if err != nil {
		return "", err
	}
	port, err := p.container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, port.Port()), nil
}

// Kill ends the server with SIGKILL. The next start has to recover from the write-ahead log.
func (p *Postgres) Kill(ctx context.Context) error {
	_, err := p.docker.ContainerKill(ctx, p.container.GetContainerID(), client.ContainerKillOptions{Signal: "KILL"})
	return err
}

// Stop shuts the server down in an orderly way.
func (p *Postgres) Stop(ctx context.Context) error {
	timeout := 10 * time.Second
	return p.container.Stop(ctx, &timeout)
}

// Start starts the server again, with its data.
func (p *Postgres) Start(ctx context.Context) error {
	_, err := p.docker.ContainerStart(ctx, p.container.GetContainerID(), client.ContainerStartOptions{})
	return err
}

// Remove deletes the server and its data.
func (p *Postgres) Remove() error { return testcontainers.TerminateContainer(p.container) }

// Connect opens a connection to the server.
func (p *Postgres) Connect(ctx context.Context) (*pgx.Conn, error) {
	address, err := p.Address(ctx)
	if err != nil {
		return nil, err
	}
	return pgx.Connect(ctx, DatabaseURL(address))
}

// CPU returns how much processor time the container has used so far.
func (p *Postgres) CPU(ctx context.Context) (time.Duration, error) {
	answer, err := p.docker.ContainerStats(ctx, p.container.GetContainerID(), client.ContainerStatsOptions{})
	if err != nil {
		return 0, err
	}
	defer func() { _ = answer.Body.Close() }()
	var stats container.StatsResponse
	if err := json.NewDecoder(answer.Body).Decode(&stats); err != nil {
		return 0, err
	}
	return time.Duration(stats.CPUStats.CPUUsage.TotalUsage), nil //nolint:gosec // nanoseconds, enough for 292 years
}

// DatabaseURL is the connection string for a server at the given address.
func DatabaseURL(address string) string {
	return fmt.Sprintf("postgres://estafet:estafet@%s/estafet?sslmode=disable", address)
}
