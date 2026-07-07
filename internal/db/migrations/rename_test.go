package migrations_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DIMO-Network/shared/pkg/db"
	"github.com/DIMO-Network/vt/internal/db/migrations"
	"github.com/DIMO-Network/vt/tests"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// TestRunGoose_RenamesLegacySchema verifies the self-healing guard in
// setupDatabase: a database still carrying the pre-fork "vehicle_triggers_api"
// schema is renamed to "vt" (SchemaName), with its contents intact, before
// goose runs. Generated models query vt.*, so without this an existing
// deployment would break after the rename. Renaming the schema also carries
// goose's own <schema>.migrations bookkeeping table across, preserving history.
func TestRunGoose_RenamesLegacySchema(t *testing.T) {
	tests.SkipIfNoDocker(t)
	ctx := context.Background()

	container, err := postgres.Run(ctx,
		"postgres:15",
		postgres.WithDatabase(migrations.SchemaName), // physical db "vt"
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		postgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = container.Terminate(ctx) })

	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "5432")
	require.NoError(t, err)

	settings := db.Settings{
		Host:     host,
		Port:     port.Port(),
		User:     "postgres",
		Password: "postgres",
		Name:     migrations.SchemaName,
		SSLMode:  "disable",
	}

	// Seed the legacy schema with a sentinel row, simulating a database
	// provisioned before the fork rename.
	seed, err := sql.Open("postgres", settings.BuildConnectionString(false))
	require.NoError(t, err)
	_, err = seed.ExecContext(ctx, `
		CREATE SCHEMA vehicle_triggers_api;
		CREATE TABLE vehicle_triggers_api.sentinel (id int);
		INSERT INTO vehicle_triggers_api.sentinel VALUES (42);`)
	require.NoError(t, err)
	require.NoError(t, seed.Close())

	// RunGoose calls setupDatabase, which should rename the schema before
	// applying migrations.
	require.NoError(t, migrations.RunGoose(ctx, []string{"up"}, settings))

	check, err := sql.Open("postgres", settings.BuildConnectionString(false))
	require.NoError(t, err)
	t.Cleanup(func() { _ = check.Close() })

	var legacy, renamed int
	require.NoError(t, check.QueryRowContext(ctx,
		`SELECT count(*) FROM information_schema.schemata WHERE schema_name = 'vehicle_triggers_api'`).Scan(&legacy))
	require.Equal(t, 0, legacy, "legacy schema should be gone after rename")
	require.NoError(t, check.QueryRowContext(ctx,
		`SELECT count(*) FROM information_schema.schemata WHERE schema_name = $1`, migrations.SchemaName).Scan(&renamed))
	require.Equal(t, 1, renamed, "vt schema should exist after rename")

	// Sentinel data survived (proving ALTER SCHEMA RENAME, not drop + recreate).
	var sentinel int
	require.NoError(t, check.QueryRowContext(ctx, `SELECT id FROM vt.sentinel`).Scan(&sentinel))
	require.Equal(t, 42, sentinel)

	// Migrations still applied on top: the triggers table exists in vt.
	var triggers int
	require.NoError(t, check.QueryRowContext(ctx,
		`SELECT count(*) FROM information_schema.tables WHERE table_schema = 'vt' AND table_name = 'triggers'`).Scan(&triggers))
	require.Equal(t, 1, triggers, "goose migrations should have run in the vt schema")
}
