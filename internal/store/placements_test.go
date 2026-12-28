package store_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// led is a store with one cluster, which leads, and runs that wait for it. The list is not checked here: that is the work of
// the package members.
func led(t *testing.T, waiting int) (*store.Store, store.Leader, []string) {
	t.Helper()
	s, _, _ := open(t)
	l, made := leads(t, s, waiting)
	return s, l, made
}

func leads(t *testing.T, s *store.Store, waiting int) (store.Leader, []string) {
	t.Helper()
	member := ids.New("mem")
	write := func(text string, args ...any) {
		_, err := s.DB.Exec(t.Context(), rq.Stmt{SQL: text, Args: args})
		require.NoError(t, err)
	}
	write("INSERT INTO gleipnir_members (id, kind, name, state, address, vote, public_key, core_pin, tags_measured, tags_stated, tags_granted, protocol,"+
		" version, default_level, adapters, tenant_id, created_at, updated_at) VALUES (?, 'cluster', ?, 'active', '', 1, '', '[]', '[]', '[]', '[]', 1, '', 'normal', '[]', ?, 1, 1)",
		member, member, s.Tenant)
	write("INSERT INTO gleipnir_member_changes (tenant_id, version, change, key, signature, made_by, created_at) VALUES (?, 1, '', '', '', '', 1)", s.Tenant)
	var made []string
	for i := range waiting {
		r, err := s.Create(t.Context(), domain.Run{ID: fmt.Sprintf("run_%026d", i), Owner: "usr_a", Kind: "command", Level: "normal", Image: "standard",
			Command: []string{"true"}, Limits: domain.Limits{TimeSeconds: 5}, Place: member}, fmt.Sprint("led", i), "hash")
		require.NoError(t, err)
		made = append(made, r.ID)
	}
	return store.Leader{Member: member, Term: 1, List: members.List{Version: 1, Round: 1, Voter: member,
		Members: map[string]members.Entry{member: {ID: member, State: members.Active, Vote: true}}}}, made
}

func idsOf(taken []store.Taken) []string {
	out := []string{}
	for _, r := range taken {
		out = append(out, r.ID)
	}
	return out
}

// A call whose answer was given up is made again under its id, and gives the same runs.
func TestTake_TheSameCallGivesTheSameRuns(t *testing.T) {
	s, l, made := led(t, 4)
	for range 2 {
		got, _, err := s.Take(t.Context(), l, "tak_a", 2)
		require.NoError(t, err)
		require.Equal(t, made[:2], idsOf(got))
	}
	moved := l
	moved.List.Version = 2
	_, _, err := s.Take(t.Context(), moved, "tak_b", 2)
	require.ErrorIs(t, err, store.ErrListMoved)
	got, _, err := s.Take(t.Context(), l, "tak_b", 5)
	require.NoError(t, err)
	require.Equal(t, made[2:], idsOf(got), "the refused call took nothing")
}

// Two members use one term. The second gets nothing and changes nothing, and the first goes on.
func TestTake_TwoMembersWithOneTerm(t *testing.T) {
	s, l, made := led(t, 2)
	got, _, err := s.Take(t.Context(), l, "tak_a", 1)
	require.NoError(t, err)
	require.Equal(t, made[:1], idsOf(got))
	other := l
	other.Member = "mem_other"
	p := domain.Placement{Number: domain.PlaceNumber{Round: 1, Position: 1}, Run: made[0], Member: "mem_other", State: domain.Placed}
	_, _, err = s.Take(t.Context(), other, "tak_b", 1)
	require.ErrorIs(t, err, store.ErrNotLeader)
	require.ErrorIs(t, s.Placed(t.Context(), other, p), store.ErrNotLeader)
	none, err := s.PlacementsOf(t.Context(), "mem_other", domain.PlaceNumber{}, 10)
	require.NoError(t, err)
	require.Empty(t, none)
	got, _, err = s.Take(t.Context(), l, "tak_c", 5)
	require.NoError(t, err)
	require.Equal(t, made[1:], idsOf(got))
	p.Member = l.Member
	require.NoError(t, s.Placed(t.Context(), l, p))
}

// between is a clock that does something at one of its calls.
type between struct {
	at time.Time
	n  int
	do func()
}

func (b *between) Now() time.Time {
	if b.n--; b.n == 0 {
		b.do()
	}
	return b.at
}

// The first of two calls is slow. Meanwhile the second brings the database up, and the run is given out and begins.
func TestRestored_ALateCallEndsNothing(t *testing.T) {
	s, l, made := led(t, 1)
	now := s.Clock.Now().Add(72 * time.Hour)
	s.Clock = &between{at: now}
	l.Seen = store.Count{Life: "lif_other", N: 1}
	_, _, err := s.Take(t.Context(), l, "tak_a", 1)
	var life store.Restore
	require.ErrorAs(t, err, &life)
	p := domain.Placement{Number: domain.PlaceNumber{Round: 1, Position: 1}, Run: made[0], Member: l.Member, State: domain.Placed}
	slow := *s
	reached := false
	slow.Clock = &between{at: now, n: 2, do: func() {
		reached = true
		// The leader finds the run in its log after all.
		next := l
		_, next.Seen, err = s.Restored(t.Context(), l, life, store.Held{Runs: made, Since: 1})
		require.NoError(t, err)
		require.NoError(t, s.Placed(t.Context(), next, p))
		_, err = s.Needs(t.Context(), p)
		require.NoError(t, err)
		require.NoError(t, s.Started(t.Context(), p))
	}}
	_, _, err = slow.Restored(t.Context(), l, life, store.Held{Since: 1})
	require.NoError(t, err)
	require.True(t, reached)
	require.NoError(t, s.Holds(t.Context(), p), "the run lives")
	_, _, err = s.Restored(t.Context(), l, life, store.Held{Since: 1})
	require.NoError(t, err)
	require.NoError(t, s.Holds(t.Context(), p), "nor does the call that comes only now end it")
}

// A restore is done. Then a take with the old count arrives late, at a copy whose clock is 5 ms behind, and begins another. It
// is moments old, so the run that waits is not ended.
func TestRestored_AClockALittleBehind(t *testing.T) {
	s, l, made := led(t, 1)
	now := s.Clock.Now().Add(72 * time.Hour)
	s.Clock = &between{at: now}
	behind := *s
	behind.Clock = &between{at: now.Add(-5 * time.Millisecond)}
	late := l
	late.Seen = store.Count{Life: "lif_other", N: 1}
	var life store.Restore
	_, _, err := s.Take(t.Context(), late, "tak_a", 1)
	require.ErrorAs(t, err, &life)
	_, _, err = s.Restored(t.Context(), l, life, store.Held{Runs: made, Since: 1})
	require.NoError(t, err)
	waits, err := s.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: "usr_a", Kind: "command", Level: "normal", Image: "standard",
		Command: []string{"true"}, Limits: domain.Limits{TimeSeconds: 5}, Place: l.Member}, "waits", "hash")
	require.NoError(t, err)
	_, err = s.DB.Exec(t.Context(), rq.Stmt{SQL: "UPDATE gleipnir_runs SET created_at = 1"})
	require.NoError(t, err)

	_, _, err = behind.Take(t.Context(), late, "tak_b", 1)
	require.ErrorAs(t, err, &life)
	_, l.Seen, err = s.Restored(t.Context(), l, life, store.Held{Runs: made, Since: 1})
	require.NoError(t, err)
	got, _, err := s.Take(t.Context(), l, "tak_c", 1)
	require.NoError(t, err)
	require.Equal(t, []string{waits.ID}, idsOf(got))
}

// Each write may arrive twice, and may hold many runs: every run that ends has one event for it. The runs have commands that
// are too long to be read together.
func TestRestored_ManyRuns(t *testing.T) {
	s, server, _ := open(t)
	l, made := leads(t, s, 1)
	for from := 1; from < 650; from += 50 {
		_, err := s.DB.Exec(t.Context(), rq.Stmt{SQL: "WITH RECURSIVE n(i) AS (SELECT ? UNION ALL SELECT i + 1 FROM n WHERE i < ?)" +
			" INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash," +
			" tenant_id, created_at, updated_at, marks) SELECT printf('run_%026d', i), owner, kind, level, image, '[\"' || hex(zeroblob(60000)) || '\"]', limits, inputs," +
			" outputs, place, state, 'copy' || i, request_hash, tenant_id, created_at, updated_at, marks FROM gleipnir_runs, n WHERE id = ?", Args: []any{from, from + 49, made[0]}})
		require.NoError(t, err)
	}
	l.Seen = store.Count{Life: "lif_other", N: 1}
	_, _, err := s.Take(t.Context(), l, "tak_a", 1)
	var life store.Restore
	require.ErrorAs(t, err, &life)
	server.Twice(true)
	held := store.Held{Runs: []string{made[0], fmt.Sprintf("run_%026d", 1)}, Since: 1}
	_, _, err = s.Restored(t.Context(), l, life, held)
	require.NoError(t, err)
	var ended, events int64
	require.NoError(t, s.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT (SELECT COUNT(*) FROM gleipnir_runs WHERE state = 'interrupted')," +
		" (SELECT COUNT(*) FROM gleipnir_runs, json_each(marks) WHERE value ->> 'state' = 'interrupted')"}, &ended, &events))
	require.EqualValues(t, 649, ended)
	require.EqualValues(t, 649, events)
}

// The write that began a restore arrives once more when that restore is over, and begins another. The name of the first one does not end it.
func TestRestored_TheSameWriteBeginsAnother(t *testing.T) {
	s, server, _ := open(t)
	l, made := leads(t, s, 1)
	old := l
	old.Seen = store.Count{Life: "lif_other", N: 1}
	arrive := server.Late()
	_, _, err := s.Take(t.Context(), old, "tak_a", 1)
	var first, second store.Restore
	require.ErrorAs(t, err, &first)
	_, l.Seen, err = s.Restored(t.Context(), l, first, store.Held{Runs: made, Since: 1})
	require.NoError(t, err)
	p := domain.Placement{Number: domain.PlaceNumber{Round: 1, Position: 1}, Run: made[0], Member: l.Member, State: domain.Placed}
	require.NoError(t, s.Placed(t.Context(), l, p))
	_, err = s.Needs(t.Context(), p)
	require.NoError(t, err)

	arrive()
	_, _, err = s.Restored(t.Context(), l, first, store.Held{Since: 1})
	require.ErrorAs(t, err, &second)
	require.NotEqual(t, first, second)
	require.NoError(t, s.Holds(t.Context(), p), "the run lives")
	_, _, err = s.Take(t.Context(), l, "tak_b", 1)
	require.ErrorAs(t, err, &second)
	_, l.Seen, err = s.Restored(t.Context(), l, second, store.Held{Open: []domain.Placement{p}, Since: 1})
	require.NoError(t, err)
	require.NoError(t, s.Holds(t.Context(), p))
	_, _, err = s.Take(t.Context(), l, "tak_c", 1)
	require.NoError(t, err)
}

// How much output a run has that was running is not known here, so its last event stands behind all of it.
func TestRestored_ARunningRun(t *testing.T) {
	s, l, made := led(t, 1)
	_, err := s.DB.Exec(t.Context(), rq.Stmt{SQL: `UPDATE gleipnir_runs SET state = 'running', marks = json_insert(marks, '$[#]', json('{"position":4,"state":"running"}'))`})
	require.NoError(t, err)
	_, _, err = s.Take(t.Context(), l, "tak_a", 1)
	require.NoError(t, err)
	l.Seen = store.Count{Life: "lif_other", N: 1}
	_, _, err = s.Take(t.Context(), l, "tak_b", 1)
	var life store.Restore
	require.ErrorAs(t, err, &life)
	_, _, err = s.Restored(t.Context(), l, life, store.Held{Ended: made, Since: 1})
	require.NoError(t, err)
	log, err := s.Log(t.Context(), made[0])
	require.NoError(t, err)
	require.Len(t, log.Marks, 3)
	require.Equal(t, domain.Interrupted, log.Marks[2].State)
	require.Zero(t, log.Marks[2].Position)
}

// Runs that ended count for no owner, and those that run do.
func TestTake_CountsOnlyWhatRuns(t *testing.T) {
	s, l, made := led(t, 1)
	many := func(from, n int, state, taken string) {
		t.Helper()
		_, err := s.DB.Exec(t.Context(), rq.Stmt{SQL: "WITH RECURSIVE n(i) AS (SELECT ? UNION ALL SELECT i + 1 FROM n WHERE i < ?)" +
			" INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash," +
			" tenant_id, created_at, updated_at, bound, taken_by) SELECT printf('run_%026d', i), 'usr_' || (i % 50), kind, level, image, command, limits, inputs," +
			" outputs, place, ?, 'copy' || i, request_hash, tenant_id, created_at + i, updated_at, bound, NULLIF(?, '') FROM gleipnir_runs, n WHERE id = ?",
			Args: []any{from, from + n - 1, state, taken, made[0]}})
		require.NoError(t, err)
	}
	many(1000, 500, "completed", "tak_x")
	many(10000, 49, "running", "tak_x")
	many(20000, 100, "queued", "")
	_, err := s.DB.Exec(t.Context(), rq.Stmt{SQL: "INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at)" +
		" SELECT tenant_id, 1, ROW_NUMBER() OVER (ORDER BY id), id, place, CASE state WHEN 'running' THEN 'placed' ELSE 'ended' END, 1 FROM gleipnir_runs WHERE taken_by = 'tak_x'"})
	require.NoError(t, err)
	got, _, err := s.Take(t.Context(), l, "tak_a", 4)
	require.NoError(t, err)
	// All owners but usr_a, who made the first run, and usr_49 have a run that runs.
	require.Equal(t, []string{made[0], "run_00000000000000000000020049"}, idsOf(got)[:2])
	require.Len(t, got, 4)
}
