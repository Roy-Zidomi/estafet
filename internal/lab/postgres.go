//go:build unix

package main

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Postgres is a real PostgreSQL server that can be killed. It writes to the disk as it does in production.
type Postgres struct {
	container *postgres.PostgresContainer
	docker    *testcontainers.DockerClient
}

const image = "postgres:18-alpine"

// StartPostgres starts an empty server in a container.
func StartPostgres(ctx context.Context) (*Postgres, error) {
	container, err := postgres.Run(ctx, image,
		postgres.WithUsername("estafet"), postgres.WithPassword("estafet"), postgres.WithDatabase("estafet"),
		testcontainers.WithCmdArgs("-c", "max_connections=200"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start PostgreSQL: %w", err)
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	return &Postgres{container: container, docker: docker}, nil
}

// Address is where the server listens. It can change with every start.
func (p *Postgres) Address(ctx context.Context) (string, error) {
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

// Connect opens a connection that does not go through the network that the harness breaks.
func (p *Postgres) Connect(ctx context.Context) (*pgx.Conn, error) {
	address, err := p.Address(ctx)
	if err != nil {
		return nil, err
	}
	return pgx.Connect(ctx, databaseURL(address))
}

func databaseURL(address string) string {
	return fmt.Sprintf("postgres://estafet:estafet@%s/estafet?sslmode=disable", address)
}
