package store_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func open(t *testing.T) (*store.Store, *rqtest.Server, *testkit.FakeClock) {
	t.Helper()
	db, server := rqtest.Open(t)
	clk := testkit.Clock(time.UnixMilli(1_800_000_000_000))
	s := &store.Store{DB: db, Tenant: "tnt_a", Clock: clk}
	require.NoError(t, s.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test"}))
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
	l, err := s.Log(t.Context(), run)
	require.NoError(t, err)
	for _, e := range l.Marks {
		out = append(out, e.Position)
	}
	return out
}

func at(run, member string, position int64) domain.Placement {
	return domain.Placement{Number: domain.PlaceNumber{Position: position}, Run: run, Member: member}
}

func TestPlaceInside_ManyAtOnce_OneWins(t *testing.T) {
	s, server, _ := open(t)
	server.Twice(true)
	r := queued(t, s, "usr_a", "k")
	member, last, err := s.Speak(t.Context(), "test", "cpy_a", time.Minute)
	require.NoError(t, err)
	require.Zero(t, last)
	var work sync.WaitGroup
	won := make(chan domain.Placement, 16)
	for i := range 16 {
		work.Go(func() {
			p := at(r.ID, member, int64(i)+1)
			err := s.PlaceInside(t.Context(), "cpy_a", p)
			if err == nil {
				won <- p
			} else if err != store.ErrMoved {
				t.Error(err)
			}
		})
	}
	work.Wait()
	require.Len(t, won, 1)
	require.Equal(t, []int64{1, 2}, positions(t, s, r.ID))
	p := <-won
	move := store.Move{Run: r.ID, From: domain.Preparing, To: domain.Starting, On: p, Position: 3}
	other := move
	other.On.Number.Position++
	require.ErrorIs(t, s.Move(t.Context(), other), store.ErrMoved)
	other = move
	other.On.Member = "mem_other"
	require.ErrorIs(t, s.Move(t.Context(), other), store.ErrMoved)
	require.NoError(t, s.Move(t.Context(), move))
	require.Error(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Starting, To: domain.Completed, On: p, Position: 4}))

	// A number that another run has is not given twice, and the run waits on.
	next := queued(t, s, "usr_a", "l")
	require.ErrorIs(t, s.PlaceInside(t.Context(), "cpy_a", at(next.ID, member, p.Number.Position)), store.ErrMoved)
	require.ErrorIs(t, s.PlaceInside(t.Context(), "cpy_b", at(next.ID, member, 99)), store.ErrMoved)
	require.NoError(t, s.PlaceInside(t.Context(), "cpy_a", at(next.ID, member, 99)))
}

// Package rq sends a write again when its answer was lost.
func TestWrites_ArrivingTwice_CountOnce(t *testing.T) {
	s, server, _ := open(t)
	server.Twice(true)
	r := queued(t, s, "usr_a", "k")
	storetest.GoOn(t, s, "test", r.ID, domain.Preparing, domain.Starting, domain.Running)
	require.Equal(t, []int64{1, 2, 3, 4}, positions(t, s, r.ID))
	on := storetest.On(t, s, "test", r.ID)
	require.NoError(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Running, To: domain.Ending, On: on, Position: 9, LeftOut: 7}))
	l, err := s.Log(t.Context(), r.ID)
	require.NoError(t, err)
	require.Len(t, l.Marks, 6)
	gap := l.Marks[4]
	require.Equal(t, domain.Event{Position: 8, At: gap.At, Type: domain.EventGap, Bytes: 7}, gap)
	require.Equal(t, domain.Ending, l.Marks[5].State)
	require.EqualValues(t, 9, l.Marks[5].Position)
	require.NoError(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Ending, To: domain.Completed, On: on, Position: 10}))
	found, err := s.PlacementsOf(t.Context(), on.Member, domain.PlaceNumber{}, 10)
	require.NoError(t, err)
	require.Len(t, found, 1)
	require.Equal(t, domain.PlacementEnded, found[0].State)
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
	none, err := s.InQueue(t.Context(), r.Place, true, 10)
	require.NoError(t, err)
	require.Empty(t, none)
}

// The check of the parent and the new row are one write, so no child slips in behind a stop.
func TestCreate_AParentThatIsOverStartsNothing(t *testing.T) {
	s, _, _ := open(t)
	parent, other := queued(t, s, "usr_a", "k"), queued(t, s, "usr_b", "k")
	child := func(owner, of, key string) (domain.Run, error) {
		return s.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: owner, Parent: of, Kind: "command", GivenLevel: parent.GivenLevel}, key, "h")
	}
	one, err := child("usr_a", parent.ID, "1")
	require.NoError(t, err)
	require.Equal(t, parent.ID, one.Parent)
	_, err = child("usr_a", other.ID, "2")
	require.ErrorIs(t, err, store.ErrParentOver, "the parent of somebody else")
	require.NoError(t, s.AskStop(t.Context(), parent, "Because."))
	_, err = child("usr_a", parent.ID, "3")
	require.ErrorIs(t, err, store.ErrParentOver)
	again, err := child("usr_a", parent.ID, "1")
	require.NoError(t, err)
	require.Equal(t, one.ID, again.ID)
	require.Equal(t, domain.ParentCause, *again.Cause)
}

// The runs of a copy that is gone are cut off, and no other copy gets them.
func TestSpeak_OneCopyAtATime(t *testing.T) {
	s, server, clk := open(t)
	server.Twice(true)
	speaks := func(who string) bool {
		t.Helper()
		member, _, err := s.Speak(t.Context(), "test", who, 30*time.Second)
		require.NoError(t, err)
		return member != ""
	}
	r := queued(t, s, "usr_a", "k")
	require.True(t, speaks("cpy_a"))
	require.NoError(t, s.PlaceInside(t.Context(), "cpy_a", at(r.ID, r.Place, 1)))
	last := clk.Now().UnixMilli()
	clk.Add(30 * time.Second)
	require.False(t, speaks("cpy_b"))
	clk.Add(time.Millisecond)
	require.True(t, speaks("cpy_b"))
	require.False(t, speaks("cpy_a"))
	require.ErrorIs(t, s.PlaceInside(t.Context(), "cpy_b", at(r.ID, r.Place, 2)), store.ErrMoved)
	none, err := s.InQueue(t.Context(), r.Place, true, 10)
	require.NoError(t, err)
	require.Empty(t, none)
	found, err := s.PlacementsOf(t.Context(), r.Place, domain.PlaceNumber{}, 10)
	require.NoError(t, err)
	require.Len(t, found, 1)
	require.Equal(t, last, *found[0].CutOffAt)
	// It may come back and say how the run ended.
	require.NoError(t, s.Move(t.Context(), store.Move{Run: r.ID, From: domain.Preparing, To: domain.Interrupted, On: at(r.ID, r.Place, 1), Position: 3}))

	require.NoError(t, s.Silent(t.Context(), "cpy_a"))
	require.False(t, speaks("cpy_a"))
	require.NoError(t, s.Silent(t.Context(), "cpy_b"))
	require.True(t, speaks("cpy_a"))
}

func TestRuns_OfTheirOwnerAndTenantOnly(t *testing.T) {
	s, _, clk := open(t)
	var made []string
	for _, k := range []string{"1", "2", "3"} {
		made = append(made, queued(t, s, "usr_a", k).ID)
		clk.Add(time.Millisecond)
	}
	page, err := s.Runs(t.Context(), "usr_a", "", 0, "", 2)
	require.NoError(t, err)
	require.Equal(t, []string{made[2], made[1]}, []string{page[0].ID, page[1].ID})
	page, err = s.Runs(t.Context(), "usr_a", "", page[1].CreatedAt, page[1].ID, 2)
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
		list, err := of.s.Runs(t.Context(), of.owner, "", 0, "", 10)
		require.NoError(t, err)
		require.Empty(t, list)
	}
}
