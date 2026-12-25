// Package testdb gives every test its own database in a real PostgreSQL server.
package testdb

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// Image is the PostgreSQL version that the project is tested with.
const Image = "postgres:18-alpine"

// One container per test binary. testcontainers removes it when the process ends.
var server = sync.OnceValues(func() (string, error) {
	// Saves the start-up time when many runs are needed, for example while looking for a flaky test.
	if external := os.Getenv("ESTAFET_TEST_DATABASE_URL"); external != "" {
		return external, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := postgres.Run(ctx, Image,
		postgres.WithUsername("estafet"), postgres.WithPassword("estafet"), postgres.WithDatabase("estafet"),
		// These tests kill processes, not PostgreSQL, so they do not need to wait for the disk.
		testcontainers.WithCmdArgs("-c", "fsync=off", "-c", "max_connections=500"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return "", err
	}
	return container.ConnectionString(ctx, "sslmode=disable")
})

// URL creates an empty database and returns its address. The database is dropped when the test ends.
func URL(t testing.TB) string {
	t.Helper()
	admin, err := server()
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	name := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	execute := func(sql string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, admin)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()
		_, err = conn.Exec(ctx, sql)
		return err
	}
	if err := execute("CREATE DATABASE " + name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		if err := execute(fmt.Sprintf("DROP DATABASE %s WITH (FORCE)", name)); err != nil {
			t.Logf("drop database: %v", err)
		}
	})
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatalf("database url: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

// New returns a store on a new database with the current schema.
func New(t testing.TB) *store.Store {
	t.Helper()
	s, err := store.Open(t.Context(), URL(t), 30)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return s
}
