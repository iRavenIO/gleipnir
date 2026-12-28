package store

import (
	"database/sql"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/require"

	root "github.com/iRavenIO/gleipnir"
)

// The places that were there become members, and the runs and sets on them name the members.
func TestMigration_PlacesBecomeMembers(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	run := func(text string, args ...any) {
		t.Helper()
		_, err := db.Exec(text, args...)
		require.NoError(t, err)
	}
	names, err := fs.Glob(root.Migrations, "migrations/*.sql")
	require.NoError(t, err)
	for _, n := range names {
		if n == "migrations/0005_members.sql" {
			run(`INSERT INTO gleipnir_places (id, kind, name, default_level, adapters, tenant_id, created_at, updated_at) VALUES ('plc_1A', 'fake', 'fake', 'normal', '["a"]', 't', 1, 2)`)
			run(`INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash, tenant_id, created_at, updated_at)
				VALUES ('run_a', '', '', '', '', '', '', '', '', 'plc_1A', '', '', '', '', 1, 1)`)
			run(`INSERT INTO gleipnir_sets (id, owner, kind, adapter, scenario, level, limits, inputs, place, state, idempotency_key, request_hash, tenant_id, created_at, updated_at)
				VALUES ('set_a', '', '', '', '', '', '', '', 'plc_1A', '', '', '', '', 1, 1)`)
		}
		text, err := fs.ReadFile(root.Migrations, n)
		require.NoError(t, err)
		run(string(text))
	}
	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM gleipnir_members m JOIN gleipnir_runs r ON r.place = m.id JOIN gleipnir_sets s ON s.place = m.id
		WHERE m.id = 'mem_1A' AND m.state = 'active' AND m.kind = 'fake' AND m.adapters = '["a"]'`).Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name = 'gleipnir_places'`).Scan(&n))
	require.Zero(t, n)
}
