//go:build integration && fakeplace

package app

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"

	root "github.com/iRavenIO/gleipnir"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/rq"
)

// The tables of an older release hold runs, and their output in rows and in objects. The owner reads the same after the upgrade.
func TestMigrate_TablesThatHoldData(t *testing.T) {
	s := prepare(t)
	names, err := fs.Glob(root.Migrations, "migrations/*.sql")
	require.NoError(t, err)
	older := fstest.MapFS{}
	for _, n := range names {
		if n < "migrations/0007" {
			text, err := fs.ReadFile(root.Migrations, n)
			require.NoError(t, err)
			older[n] = &fstest.MapFile{Data: text}
		}
	}
	require.Len(t, older, 6)
	_, err = migrate.RQLite(t.Context(), s.db, product, older)
	require.NoError(t, err)
	write := func(sql string, args ...any) {
		t.Helper()
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: sql, Args: args})
		require.NoError(t, err)
	}
	user := ids.New("usr")
	fake, cluster := ids.New("mem"), ids.New("mem")
	for id, kind := range map[string]string{fake: "fake", cluster: "cluster"} {
		write("INSERT INTO gleipnir_members (id, kind, name, state, address, vote, public_key, core_pin, tags_measured, tags_stated, tags_granted, protocol,"+
			" version, default_level, adapters, tenant_id, created_at, updated_at) VALUES (?, ?, ?, 'active', '', 0, '', '[]', '[]', '[]', '[]', 0, '', 'normal', '[]', ?, 1, 1)",
			id, kind, kind, s.issuer.Tenant)
	}
	now := time.Now().UnixMilli()
	written := map[string][]any{}
	at := time.UnixMilli(now).UTC().Format("2006-01-02T15:04:05.000Z")
	made := func(place, state string, copy, endedAt any, states ...string) string {
		t.Helper()
		id := ids.New("run")
		write("INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, cause, follower, idempotency_key,"+
			" request_hash, tenant_id, created_at, updated_at, ended_at) VALUES (?, ?, 'command', 'normal', 'standard', '[\"sh\",\"-c\",\"echo new\"]',"+
			" '{\"time_seconds\":60}', '{}', '[]', ?, ?, NULL, ?, ?, '', ?, ?, ?, ?)", id, user, place, state, copy, id, s.issuer.Tenant, now, now, endedAt)
		for i, to := range states {
			write("INSERT INTO gleipnir_events (run_id, position, happened_at, type, state) VALUES (?, ?, ?, 'state', ?)", id, i+1, now, to)
			written[id] = append(written[id], map[string]any{"position": float64(i + 1), "at": at, "type": "state", "state": to})
		}
		return id
	}
	began := []string{"queued", "preparing", "starting", "running"}
	done := made(fake, "completed", "cpy_old", now, began...)
	write("INSERT INTO gleipnir_events (run_id, position, happened_at, type, stream, data) VALUES (?, 5, ?, 'output', 'stdout', ?)", done, now, []byte("a row, "))
	write("INSERT INTO gleipnir_events (run_id, position, happened_at, type, stream, bytes, in_store) VALUES (?, 6, ?, 'output', 'stderr', 9, 1)", done, now)
	write("INSERT INTO gleipnir_events (run_id, position, happened_at, type, bytes) VALUES (?, 7, ?, 'gap', 3)", done, now)
	write("INSERT INTO gleipnir_events (run_id, position, happened_at, type, state) VALUES (?, 8, ?, 'state', 'ending'), (?, 9, ?, 'state', 'completed')", done, now, done, now)
	require.NoError(t, s.stack.Blob(product).Put(t.Context(), files.Output(files.Of(done), 6), strings.NewReader("an object"), 9))
	had := made(fake, "running", "cpy_old", nil, began...)
	placed := made(cluster, "preparing", cluster, nil, began[:2]...)
	write("INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at) VALUES (?, 1, 1, ?, ?, 'placed', ?)", s.issuer.Tenant, placed, cluster, now)
	waits := made(fake, "queued", nil, nil, began[:1]...)

	s.migrate()
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	follow.drain()
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin", "sub": user})
	// Until its output is moved the events of a run answer 503.
	for {
		status, _ := s.call(me, "GET", runs+"/"+done+"/events", "", "")
		if status == 200 {
			break
		}
		require.Equal(t, 503, status)
		time.Sleep(50 * time.Millisecond)
	}
	require.Equal(t, "a row, an object", s.output(me, done))
	_, out := s.call(me, "GET", runs+"/"+done+"/events", "", "")
	require.Len(t, out["events"], 9)
	require.Equal(t, "gap", out["events"].([]any)[6].(map[string]any)["type"])
	require.Equal(t, "interrupted", s.ended(me, had)["state"])
	_, out = s.call(me, "GET", runs+"/"+had+"/events", "", "")
	require.Len(t, out["events"], 5)
	require.Equal(t, "completed", s.ended(me, waits)["state"])
	require.Equal(t, "new\n", s.output(me, waits))
	require.Equal(t, "preparing", s.until(me, placed, "preparing")["state"])
	for id, before := range written {
		_, out := s.call(me, "GET", runs+"/"+id+"/events", "", "")
		require.Equal(t, before, out["events"].([]any)[:len(before)], id)
	}
	_, out = s.call(me, "GET", runs+"/"+placed+"/events", "", "")
	require.Len(t, out["events"], 2)
	require.Equal(t, []string{"0"}, s.read("SELECT CAST(COUNT(*) AS TEXT) FROM gleipnir_unmoved"))
}

// The process that has a run is killed. Another one speaks for the member after a while, takes what waits, and leaves that run alone.
func TestFollow_KilledAndAnotherTakesOver(t *testing.T) {
	s := prepare(t)
	s.migrate()
	api, first := s.start("api"), s.start("follow")
	api.drain()
	first.drain()
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})
	marks := filepath.Join(t.TempDir(), "starts")
	id := s.create(me, 600, "echo begun >> "+marks+"; sleep 60")
	s.until(me, id, "running")
	second := s.start("follow")
	second.drain()
	require.NoError(t, first.cmd.Process.Kill())
	next := s.create(me, 60, "echo next")
	require.Equal(t, "completed", s.ended(me, next)["state"])
	require.Equal(t, "next\n", s.output(me, next))

	require.Equal(t, "running", s.until(me, id, "running")["state"], "nobody knows how it ended")
	began, err := os.ReadFile(marks)
	require.NoError(t, err)
	require.Equal(t, "begun\n", string(began))
	member := s.read("SELECT id FROM gleipnir_members")
	require.Len(t, member, 1)
	shown := func(run string) any {
		t.Helper()
		status, out := s.call(me, "GET", "/gleipnir/v1/members/"+member[0]+"/runs", "", "")
		require.Equal(t, 200, status)
		for _, r := range out["runs"].([]any) {
			if r := r.(map[string]any); r["run"] == run {
				return r["state"]
			}
		}
		return nil
	}
	require.Equal(t, "ended", shown(next))
	// A member is silent after 90 seconds. The test does not wait for them.
	done, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE gleipnir_placements SET cut_off_at = cut_off_at - 90000 WHERE run_id = ? AND cut_off_at IS NOT NULL", Args: []any{id}})
	require.NoError(t, err)
	require.EqualValues(t, 1, done[0].RowsAffected)
	require.Equal(t, "cut_off", shown(id))
	second.stop(t)
	require.Equal(t, "running", s.until(me, id, "running")["state"])
}
