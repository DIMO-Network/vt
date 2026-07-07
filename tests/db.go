package tests

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/DIMO-Network/shared/pkg/db"
	"github.com/DIMO-Network/vt/internal/db/migrations"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// DockerAvailable reports whether DOCKER_HOST or a known local Docker socket is
// reachable. Callers without a *testing.T (e.g. TestMain) use this to decide
// whether to attempt container setup.
func DockerAvailable() bool {
	if os.Getenv("DOCKER_HOST") != "" {
		return true
	}
	for _, sock := range []string{
		"/var/run/docker.sock",
		os.ExpandEnv("$HOME/.docker/run/docker.sock"),
		os.ExpandEnv("$HOME/.colima/default/docker.sock"),
	} {
		if _, err := os.Stat(sock); err == nil {
			return true
		}
	}
	return false
}

// SkipIfNoDocker skips the test when neither DOCKER_HOST nor a known local
// Docker socket is reachable. Lets unit-style runs (CI without Docker, dev
// laptops without Docker Desktop running) avoid testcontainers panics.
func SkipIfNoDocker(t *testing.T) {
	t.Helper()
	if !DockerAvailable() {
		t.Skip("docker not available; set DOCKER_HOST or start Docker to run this test")
	}
}

type TestContainer struct {
	container testcontainers.Container
	DB        *sql.DB
	Settings  db.Settings
	onceSetup sync.Once
	refs      atomic.Int64
}

var globalTestContainer TestContainer

func (tc *TestContainer) TeardownIfLastTest(t *testing.T) {
	tc.refs.Add(1)
	t.Cleanup(func() {
		refs := tc.refs.Add(-1)
		if refs != 0 {
			return
		}
		tc.Close()
		// reset the onceSetup to allow the next test to run if this one is closed
		globalTestContainer.onceSetup = sync.Once{}
	})
}

func (tc *TestContainer) Close() {
	_ = tc.container.Terminate(context.Background())
	_ = tc.DB.Close()
}

func SetupTestContainer(t *testing.T) *TestContainer {
	SkipIfNoDocker(t)
	globalTestContainer.onceSetup.Do(func() {
		tc, err := NewTestContainer(context.Background())
		require.NoError(t, err)
		globalTestContainer.container = tc.container
		globalTestContainer.DB = tc.DB
		globalTestContainer.Settings = tc.Settings
	})
	globalTestContainer.TeardownIfLastTest(t)
	return &globalTestContainer
}

// NewTestContainer starts a fresh postgres:15 container, applies migrations, and
// returns a TestContainer whose lifecycle the caller owns via Close(). Unlike
// SetupTestContainer it uses no global singleton and registers no cleanup, so it
// is safe to call once from a package-level TestMain and share the result across
// parallel tests — nothing can terminate the container mid-suite while a test
// still holds its connection settings.
func NewTestContainer(ctx context.Context) (*TestContainer, error) {
	tc := &TestContainer{}
	var err error
	tc.container, err = postgres.Run(ctx,
		"postgres:15",
		postgres.WithDatabase(migrations.SchemaName),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres container: %w", err)
	}

	host, err := tc.container.Host(ctx)
	if err != nil {
		return nil, fmt.Errorf("get container host: %w", err)
	}
	port, err := tc.container.MappedPort(ctx, "5432")
	if err != nil {
		return nil, fmt.Errorf("get mapped port: %w", err)
	}

	tc.Settings = db.Settings{
		Host:     host,
		Port:     port.Port(),
		User:     "postgres",
		Password: "postgres",
		Name:     migrations.SchemaName,
		SSLMode:  "disable",
	}

	tc.DB, err = sql.Open("postgres", tc.Settings.BuildConnectionString(true))
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}

	if err := migrations.RunGoose(ctx, []string{"up"}, tc.Settings); err != nil {
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	return tc, nil
}
