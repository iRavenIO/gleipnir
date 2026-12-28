package store_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func open(t *testing.T) (*store.Store, *rqtest.Server, *testkit.FakeClock) {
	t.Helper()
	db, server := rqtest.Open(t)
	clk := testkit.Clock(time.UnixMilli(1_800_000_000_000))
	s := &store.Store{DB: db, Tenant: "tnt_a", Clock: clk}
	require.NoError(t, s.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test", DefaultLevel: "normal"}))
	return s, server, clk
}

func queued(t *testing.T, s *store.Store, owner, key string) domain.Run {
	t.Helper()
	at, err := s.Place(t.Context(), "")
	require.NoError(t, err)
	r, err := s.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: owner, Kind: "command", Level: "normal", Image: "standard",
		Command: []string{"true"}, Limits: domain.Limits{TimeSeconds: 5}, Place: at.ID}, key, "hash")
	require.NoError(t, err)
	return r
}

func positions(t *testing.T, s *store.Store, run string) (out []int64) {
	t.Helper()
	events, err := s.Events(t.Context(), run, 0, 200)
	require.NoError(t, err)
	for _, e := range events {
		out = append(out, e.Position)
	}
	return out
}

func TestMove_ManyWriters_OneWins(t *testing.T) {
	s, _, _ := open(t)
	r := queued(t, s, "usr_a", "k")
	var work sync.WaitGroup
	won := make(chan string, 16)
	for range 16 {
		me := ids.New("cpy")
		work.Go(func() {
			err := s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Queued, To: domain.Preparing, Next: me, Position: 2})
			if err == nil {
				won <- me
			} else if err != store.ErrMoved {
				t.Error(err)
			}
		})
	}
	work.Wait()
	require.Len(t, won, 1)
	require.Equal(t, []int64{1, 2}, positions(t, s, r.ID))
	winner := <-won
	require.ErrorIs(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Preparing, To: domain.Starting, Follower: "cpy_other",
		Next: "cpy_other", Position: 3}), store.ErrMoved)
	require.NoError(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Preparing, To: domain.Starting, Follower: winner,
		Next: winner, Position: 3}))
	require.Error(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Starting, To: domain.Completed, Follower: winner, Next: winner, Position: 4}))
}

// Package rq sends a write again when its answer was lost.
func TestWrites_ArrivingTwice_CountOnce(t *testing.T) {
	s, server, _ := open(t)
	server.Twice(true)
	r := queued(t, s, "usr_a", "k")
	for i, to := range []domain.State{domain.Preparing, domain.Starting, domain.Running} {
		from := []domain.State{domain.Queued, domain.Preparing, domain.Starting}[i]
		m := store.Move{Run: r.ID, From: from, To: to, Follower: "cpy_a", Next: "cpy_a", Position: int64(i) + 2}
		if i == 0 {
			m.Follower = ""
		}
		require.NoError(t, s.Move(t.Context(), m))
	}
	said := []domain.Event{{Position: 5, Type: "output", Stream: "stdout", Data: []byte{0, 255, 'a'}}, {Position: 6, Type: "gap", Bytes: 7}}
	require.NoError(t, s.Append(t.Context(), r.ID, "cpy_a", said))
	require.ErrorIs(t, s.Append(t.Context(), r.ID, "cpy_b", []domain.Event{{Position: 7, Type: "output", Data: []byte("x")}}), store.ErrMoved)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, positions(t, s, r.ID))
	got, err := s.Events(t.Context(), r.ID, 4, 1)
	require.NoError(t, err)
	require.Equal(t, said[:1], got)
	last, err := s.LastPosition(t.Context(), r.ID)
	require.NoError(t, err)
	require.EqualValues(t, 6, last)
}

func TestMove_OntoATakenPosition_ChangesNothing(t *testing.T) {
	s, server, _ := open(t)
	r := queued(t, s, "usr_a", "k")
	move := func(from, to domain.State, follower string, position int64) error {
		return s.Move(t.Context(), store.Move{Run: r.ID, From: from, To: to, Follower: follower, Next: "cpy_a", Position: position})
	}
	require.NoError(t, move(domain.Queued, domain.Preparing, "", 2))
	require.NoError(t, move(domain.Preparing, domain.Starting, "cpy_a", 3))
	require.NoError(t, move(domain.Starting, domain.Running, "cpy_a", 4))
	require.NoError(t, s.Append(t.Context(), r.ID, "cpy_a", []domain.Event{{Position: 5, Type: "output", Stream: "stdout", Data: []byte("late")}}))
	require.ErrorIs(t, move(domain.Running, domain.Ending, "cpy_a", 5), store.ErrTaken)
	now, err := s.Run(t.Context(), "usr_a", r.ID)
	require.NoError(t, err)
	require.Equal(t, domain.Running, now.State)
	server.Twice(true)
	require.NoError(t, move(domain.Running, domain.Ending, "cpy_a", 6))
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, positions(t, s, r.ID))
}

func TestCreate_SameKey(t *testing.T) {
	s, _, _ := open(t)
	first := queued(t, s, "usr_a", "k")
	require.Equal(t, first, queued(t, s, "usr_a", "k"))
	require.NotEqual(t, first.ID, queued(t, s, "usr_b", "k").ID, "a key belongs to a person")
	_, err := s.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: "usr_a"}, "k", "other")
	require.ErrorIs(t, err, store.ErrOtherRequest)
}

func TestAskStop_OfAQueuedRun_EndsIt(t *testing.T) {
	s, server, _ := open(t)
	server.Twice(true)
	r := queued(t, s, "usr_a", "k")
	for range 2 {
		require.NoError(t, s.AskStop(t.Context(), r, "Because."))
	}
	got, err := s.Run(t.Context(), "usr_a", r.ID)
	require.NoError(t, err)
	require.Equal(t, domain.Interrupted, got.State)
	require.Equal(t, "Because.", *got.Cause)
	require.NotNil(t, got.EndedAt)
	require.Equal(t, []int64{1, 2}, positions(t, s, r.ID))
	none, err := s.InQueue(t.Context(), "test", true, 10)
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestAdopt_OnlyFromAFollowerThatIsGone(t *testing.T) {
	s, _, clk := open(t)
	r := queued(t, s, "usr_a", "k")
	require.NoError(t, s.Seen(t.Context(), "cpy_a"))
	require.NoError(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Queued, To: domain.Preparing, Next: "cpy_a", Position: 2}))
	adopt := func(who string) int {
		require.NoError(t, s.Seen(t.Context(), who))
		got, err := s.Adopt(t.Context(), who, "test", 30*time.Second, 10)
		require.NoError(t, err)
		return len(got)
	}
	clk.Add(30 * time.Second)
	require.Zero(t, adopt("cpy_b"))
	clk.Add(time.Millisecond)
	require.Equal(t, 1, adopt("cpy_b"))
	require.Zero(t, adopt("cpy_c"))
	require.ErrorIs(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Preparing, To: domain.Starting, Follower: "cpy_a", Next: "cpy_a",
		Position: 3}), store.ErrMoved)
}

func TestRuns_OfTheirOwnerAndTenantOnly(t *testing.T) {
	s, _, clk := open(t)
	var made []string
	for _, k := range []string{"1", "2", "3"} {
		made = append(made, queued(t, s, "usr_a", k).ID)
		clk.Add(time.Millisecond)
	}
	page, err := s.Runs(t.Context(), "usr_a", 0, "", 2)
	require.NoError(t, err)
	require.Equal(t, []string{made[2], made[1]}, []string{page[0].ID, page[1].ID})
	page, err = s.Runs(t.Context(), "usr_a", page[1].CreatedAt, page[1].ID, 2)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, made[0], page[0].ID)
	other := *s
	other.Tenant = "tnt_b"
	for _, of := range []struct {
		s     *store.Store
		owner string
	}{{s, "usr_b"}, {&other, "usr_a"}} {
		got, err := of.s.Run(t.Context(), of.owner, made[0])
		require.NoError(t, err)
		require.Nil(t, got)
		list, err := of.s.Runs(t.Context(), of.owner, 0, "", 10)
		require.NoError(t, err)
		require.Empty(t, list)
	}
}
