package store

import (
	"database/sql"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/require"

	root "github.com/iRavenIO/gleipnir"
)

// The places that were there become members, and the runs on them name the members.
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
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM gleipnir_members m JOIN gleipnir_runs r ON r.place = m.id
		WHERE m.id = 'mem_1A' AND m.state = 'active' AND m.kind = 'fake'`).Scan(&n))
	require.Equal(t, 1, n)
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name = 'gleipnir_places'`).Scan(&n))
	require.Zero(t, n)
}

// The changes of the state of a run come into its row, its output waits to be moved, and a run that a copy had ends.
func TestMigration_EventsLeaveTheirRows(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	run := func(text string) {
		t.Helper()
		_, err := db.Exec(text)
		require.NoError(t, err)
	}
	names, err := fs.Glob(root.Migrations, "migrations/*.sql")
	require.NoError(t, err)
	for _, n := range names {
		if n == "migrations/0007_events.sql" {
			run(`INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, place, state, follower, idempotency_key, request_hash, tenant_id, created_at, updated_at)
				VALUES ('run_a', '', '', '', '', '', '', '', 'completed', 'cpy', 'a', '', '', 1, 9), ('run_b', '', '', '', '', '', '', '', 'running', 'cpy', 'b', '', '', 1, 9),
				('run_c', '', '', '', '', '', '', '', 'queued', NULL, 'c', '', '', 1, 9), ('run_d', '', '', '', '', '', '', 'mem', 'preparing', 'mem', 'd', '', '', 1, 9)`)
			run(`INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at) VALUES ('', 1, 1, 'run_d', 'mem', 'placed', 1)`)
			run(`INSERT INTO gleipnir_events (run_id, position, happened_at, type, state, cause, stream, data) VALUES
				('run_a', 1, 5, 'state', 'queued', NULL, NULL, NULL), ('run_a', 2, 6, 'output', NULL, NULL, 'stdout', x'61'), ('run_a', 3, 7, 'state', 'completed', 'So.', NULL, NULL),
				('run_b', 1, 5, 'state', 'running', NULL, NULL, NULL), ('run_b', 2, 6, 'output', NULL, NULL, 'stdout', x'61'),
				('run_c', 1, 5, 'state', 'queued', NULL, NULL, NULL), ('run_d', 1, 5, 'state', 'queued', NULL, NULL, NULL)`)
		}
		text, err := fs.ReadFile(root.Migrations, n)
		require.NoError(t, err)
		run(string(text))
	}
	for id, want := range map[string][2]string{
		"run_a": {"completed", `[{"position":1,"at":5,"state":"queued","cause":null},{"position":3,"at":7,"state":"completed","cause":"So."}]`},
		"run_b": {"interrupted", `[{"position":1,"at":5,"state":"running","cause":null},{"position":3,"at":9,"state":"interrupted",` +
			`"cause":"The part of the runner that watched the run was lost, and the end of the run with it."}]`},
		"run_c": {"queued", `[{"position":1,"at":5,"state":"queued","cause":null}]`},
		"run_d": {"preparing", `[{"position":1,"at":5,"state":"queued","cause":null}]`},
	} {
		var state, marks string
		require.NoError(t, db.QueryRow(`SELECT state, marks FROM gleipnir_runs WHERE id = ?`, id).Scan(&state, &marks))
		require.Equal(t, want, [2]string{state, marks})
	}
	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM gleipnir_unmoved`).Scan(&n))
	require.Equal(t, 2, n)
}

// Sets go, with a database that has one. Their runs stay, without files that nobody could find, and no other run changes.
func TestMigration_NoSets(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	run := func(text string) {
		t.Helper()
		_, err := db.Exec(text)
		require.NoError(t, err)
	}
	names, err := fs.Glob(root.Migrations, "migrations/*.sql")
	require.NoError(t, err)
	for _, n := range names {
		if n == "migrations/0011_no_sets.sql" {
			for id, set := range map[string]string{"run_a": "'set_a'", "run_b": "NULL"} {
				run(`INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash, tenant_id, created_at, updated_at, set_id, number)
					VALUES ('` + id + `', 'usr_a', '', '', '', '', '', '', '', '', 'completed', '` + id + `', '', '', 1, 1, ` + set + `, 1)`)
				run(`INSERT INTO gleipnir_input_parts (run_id, input, position, bytes, sha256, object, created_at) VALUES ('` + id + `', 'workspace', 0, 1, '', '', 1)`)
				run(`INSERT INTO gleipnir_unmoved (run_id, position, happened_at, type) VALUES ('` + id + `', 1, 1, 'output')`)
			}
			run(`INSERT INTO gleipnir_sets (id, owner, kind, adapter, scenario, level, limits, inputs, place, state, idempotency_key, request_hash, tenant_id, created_at, updated_at)
				VALUES ('set_a', '', '', '', '', '', '', '', '', 'running', '', '', '', 1, 1)`)
			run(`INSERT INTO gleipnir_lines (set_id, number, name, command, state, created_at, updated_at) VALUES ('set_a', 1, '', '', 'running', 1, 1)`)
		}
		text, err := fs.ReadFile(root.Migrations, n)
		require.NoError(t, err)
		run(string(text))
	}
	count := func(from string) (n int) {
		t.Helper()
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+from).Scan(&n))
		return n
	}
	require.Equal(t, 2, count("gleipnir_runs"))
	for _, table := range []string{"gleipnir_input_parts", "gleipnir_unmoved"} {
		require.Equal(t, 1, count(table+" WHERE run_id = 'run_b'"), table)
		require.Zero(t, count(table+" WHERE run_id = 'run_a'"), table)
	}
	require.Zero(t, count("sqlite_master WHERE name LIKE '%set%' OR name = 'gleipnir_lines'"))
}
