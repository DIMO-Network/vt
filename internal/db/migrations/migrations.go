package migrations

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"sync"
	"time"

	"github.com/DIMO-Network/shared/pkg/db"
	"github.com/pressly/goose/v3"
)

// SchemaName is the name of the schema to use for the database.
const SchemaName = "vt"

//go:embed *.sql
var baseFS embed.FS

var migrationLock sync.Mutex

// RunGoose runs the goose command with the provided arguments.
// args should be the command and the arguments to pass to goose.
// eg RunGoose(ctx, []string{"up", "-v"}, db).
func RunGoose(ctx context.Context, gooseArgs []string, settings db.Settings) error {
	db, err := setupDatabase(ctx, settings)
	if err != nil {
		return fmt.Errorf("failed to setup database: %w", err)
	}
	migrationLock.Lock()
	defer migrationLock.Unlock()
	if len(gooseArgs) == 0 {
		return fmt.Errorf("command not provided")
	}
	cmd := gooseArgs[0]
	var args []string
	if len(gooseArgs) > 1 {
		args = gooseArgs[1:]
	}
	setMigrations(baseFS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("failed to set dialect: %w", err)
	}
	goose.SetTableName(SchemaName + ".migrations")
	err = goose.RunContext(ctx, cmd, db, ".", args...)
	if err != nil {
		return fmt.Errorf("failed to run goose command: %w", err)
	}
	return nil
}

// setMigrations sets the migrations for the goose tool.
// this will reset the global migrations and FS to avoid any unwanted migrations registers.
func setMigrations(baseFS embed.FS) {
	goose.SetBaseFS(baseFS)
	goose.ResetGlobalMigrations()
}
func setupDatabase(ctx context.Context, settings db.Settings) (*sql.DB, error) {
	// setup database
	db, err := sql.Open("postgres", settings.BuildConnectionString(true))
	if err != nil {
		return nil, fmt.Errorf("failed to open db connection: %w", err)
	}
	_ = db.Ping()               // warm up the connection
	time.Sleep(5 * time.Second) // wait for the database to be available
	if err = db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping db after 5s: %w", err)
	}

	// Self-healing rename for databases provisioned under the pre-fork schema
	// name (vehicle_triggers_api). Runs before CREATE SCHEMA below and before
	// goose reads its bookkeeping table so the migration history — which lives
	// in <schema>.migrations — is carried over intact. Idempotent: no-op on
	// fresh DBs (old schema absent) and on already-renamed DBs (vt present).
	const renameLegacySchema = `
DO $$
BEGIN
	IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'vehicle_triggers_api')
	   AND NOT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = '` + SchemaName + `') THEN
		ALTER SCHEMA vehicle_triggers_api RENAME TO ` + SchemaName + `;
	END IF;
END $$;`
	if _, err = db.ExecContext(ctx, renameLegacySchema); err != nil {
		return nil, fmt.Errorf("could not rename legacy schema: %w", err)
	}

	_, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+SchemaName+";")
	if err != nil {
		return nil, fmt.Errorf("could not create schema: %w", err)
	}

	return db, nil
}
