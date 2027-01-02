package placement

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

var began = time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)

func quick(c *config) {
	c.HeartbeatTimeout, c.ElectionTimeout, c.LeaderLeaseTimeout = 20*time.Millisecond, 20*time.Millisecond, 20*time.Millisecond
}

func stored(t *testing.T, p *kubetest.Pod, round uint64) *raftstore.Store {
	t.Helper()
	s, err := raftstore.Open(t.Context(), p, testkit.Clock(began), round, time.Millisecond)
	require.NoError(t, err)
	return s
}

// begins opens a log whose entries nobody waits for.
func begins(t *testing.T, s Stores, member string, round uint64) *Log {
	t.Helper()
	l, err := open(s, member, round, quick)
	require.NoError(t, err)
	t.Cleanup(l.Close)
	go func() {
		for range l.Committed() {
		}
	}()
	return l
}

func leads(t *testing.T, l *Log) *Log {
	t.Helper()
	require.Eventually(t, l.IsLeader, time.Minute, time.Millisecond)
	return l
}

func taken(id string) Entry {
	return Entry{Kind: Taken, Take: &Run{ID: id, Owner: "usr_a", Where: []string{"arch=arm64"}, Level: "normal"}}
}

func says(t *testing.T, l *Log, e Entry, took bool) Applied {
	t.Helper()
	a, err := l.Propose(e)
	require.NoError(t, err)
	require.Equal(t, took, a.Took, "%+v", e)
	require.Equal(t, e, a.Entry)
	return a
}

// permutations calls do with every order of the numbers below n.
func permutations(n int, do func(order []int)) {
	var next func(order []int)
	next = func(order []int) {
		if len(order) == n {
			do(order)
			return
		}
		for i := range n {
			if !slices.Contains(order, i) {
				next(append(slices.Clone(order), i))
			}
		}
	}
	next(nil)
}

// In every order of arrival the first placement of a run that was taken in stands, and so does the first word about its end.
func TestMachine_EveryOrder(t *testing.T) {
	run, one, two := ids.New("run"), ids.New("mem"), ids.New("mem")
	words := []Entry{taken(run), {Kind: Placed, Run: run, Member: one}, {Kind: Placed, Run: run, Member: two}, taken(run), {Kind: Ended, Run: run},
		{Kind: Lost, Run: run, Contact: &began}, {Kind: Told, Run: run}}
	orders := 0
	permutations(len(words), func(order []int) {
		orders++
		m := newMachine()
		var want Item
		for i, n := range order {
			e, at := words[n], uint64(i+1)
			if e.Kind == Ended || e.Kind == Lost {
				e.Position = want.Position
			}
			b, err := json.Marshal(e)
			require.NoError(t, err)
			took := true
			switch {
			case e.Kind == Taken && want.ID == "":
				want.Run, want.TakenAt = *e.Take, at
			case e.Kind == Placed && want.ID != "" && want.State == "":
				want.State, want.Member, want.Position = Placed, e.Member, at
			case (e.Kind == Ended || e.Kind == Lost) && want.ID != "" && want.EndedAt == nil:
				want.State, want.EndedAt, want.Contact = e.Kind, &began, e.Contact
			case e.Kind == Told && want.EndedAt != nil:
				want.Told = true
			default:
				took = false
			}
			a := m.Apply(&raft.Log{Index: at, Data: b, AppendedAt: began}).(Applied)
			require.Equal(t, took, a.Took, "%v at %d", order, i)
			if want.ID == "" {
				require.Empty(t, m.all())
			} else {
				require.Equal(t, []Item{want}, m.all(), "%v at %d", order, i)
			}
		}
	})
	require.Equal(t, 5040, orders)
}

// A word about an older or a newer placement of the run changes nothing, and an ended run stays until the installation knows and a day is over.
func TestMachine_HowLongARunStays(t *testing.T) {
	m, at, n := newMachine(), began, uint64(0)
	say := func(e Entry) bool {
		n++
		b, err := json.Marshal(e)
		require.NoError(t, err)
		return m.Apply(&raft.Log{Index: n, Data: b, AppendedAt: at}).(Applied).Took
	}
	run := ids.New("run")
	require.True(t, say(taken(run)))
	require.True(t, say(Entry{Kind: Placed, Run: run, Member: ids.New("mem")}))
	require.False(t, say(Entry{Kind: Ended, Run: run, Position: 1}))
	require.False(t, say(Entry{Kind: Lost, Run: run, Contact: &began}))
	require.False(t, say(Entry{Kind: Told, Run: run}))
	require.True(t, say(Entry{Kind: Ended, Run: run, Position: 2}))
	at = at.Add(100 * 24 * time.Hour)
	require.True(t, say(Entry{Kind: Seen, Seen: "a.1"}))
	require.False(t, say(Entry{Kind: Seen, Seen: "a.1"}))
	require.Len(t, m.all(), 1, "the installation does not know yet")
	at = began
	require.True(t, say(Entry{Kind: Told, Run: run}))
	at = began.Add(keepEnded)
	require.True(t, say(Entry{Kind: Seen, Seen: "a.2"}))
	require.Len(t, m.all(), 1)
	require.False(t, say(taken(run)), "it is not taken in again")
	at = at.Add(time.Second)
	require.True(t, say(Entry{Kind: Seen, Seen: "a.3"}))
	require.Empty(t, m.all())
	require.Equal(t, began, m.Since)
}

// The values of the patience that a member may still go by stand beside the newest one until every member has that.
func TestMachine_ThePatienceBefore(t *testing.T) {
	m, n := newMachine(), uint64(0)
	say := func(k Kind, seconds int64) bool {
		n++
		b, err := json.Marshal(Entry{Kind: k, Seconds: seconds})
		require.NoError(t, err)
		return m.Apply(&raft.Log{Index: n, Data: b, AppendedAt: began}).(Applied).Took
	}
	is := func(now, before int64) {
		t.Helper()
		require.Equal(t, [2]int64{now, before}, [2]int64{m.Patience, m.Before})
	}
	require.True(t, say(Patience, 7200))
	is(7200, 0)
	require.False(t, say(Patience, 7200))
	require.False(t, say(Settled, 7200))
	require.True(t, say(Patience, 3600))
	is(3600, 7200)
	require.True(t, say(Patience, 9000))
	is(9000, 7200)
	require.True(t, say(Patience, 600))
	is(600, 9000)
	require.False(t, say(Settled, 9000), "a word about an older value")
	require.True(t, say(Settled, 600))
	is(600, 0)
}

func TestLog(t *testing.T) {
	member := ids.New("mem")
	server := kubetest.New(t, testkit.Clock(began))
	kept := Memory(1)
	for name, start := range map[string]func() Stores{"in memory": func() Stores { return kept }, "in the cluster": func() Stores { return stored(t, server.Pod(), 1) }} {
		t.Run(name, func(t *testing.T) {
			l, err := open(start(), member, 1, quick)
			require.NoError(t, err)
			t.Cleanup(l.Close)
			leads(t, l)
			require.Zero(t, l.Since())
			require.EqualValues(t, 1, l.Round())
			require.NotZero(t, l.Term())

			one, two, bad := ids.New("run"), ids.New("run"), ids.New("run")
			says(t, l, taken(one), true)
			says(t, l, taken(two), true)
			p := says(t, l, Entry{Kind: Placed, Run: two, Member: member}, true)
			says(t, l, Entry{Kind: Placed, Run: two, Member: ids.New("mem")}, false)
			says(t, l, Entry{Kind: Placed, Run: bad, Member: member}, false)
			says(t, l, Entry{Kind: Seen, Seen: "lif_a.7"}, true)
			for _, e := range []Entry{{}, {Kind: "other"}, {Kind: Placed, Run: one}, {Kind: Placed, Run: "a", Member: member}, {Kind: Taken}, {Kind: Seen},
				{Kind: Told, Run: one, Position: 1}, {Kind: Seen, Seen: strings.Repeat("a", MostBytes)}, {Kind: Ended, Run: one, Member: member},
				{Kind: Lost, Run: one}, {Kind: Ended, Run: one, Contact: &began}, {Kind: Patience}, {Kind: Settled, Seconds: -1}, {Kind: Told, Run: one, Seconds: 1}} {
				_, err := l.Propose(e)
				require.ErrorIs(t, err, ErrInvalid)
			}
			all := l.Items()
			require.Len(t, all, 2)
			require.Equal(t, []string{one, two}, []string{all[0].ID, all[1].ID})
			require.Equal(t, domain.PlaceNumber{Round: 1, Position: int64(p.At)}, l.Number(all[1]))
			first := []Applied{<-l.Committed(), <-l.Committed(), <-l.Committed()}
			require.Equal(t, p, first[2])
			require.NoError(t, l.raft.Snapshot().Error())
			says(t, l, Entry{Kind: Ended, Run: two, Position: p.At}, true)
			all = l.Items()
			l.Close()
			_, err = l.Propose(taken(bad))
			require.Error(t, err)

			l, err = open(start(), member, 1, quick)
			require.NoError(t, err)
			t.Cleanup(l.Close)
			leads(t, l)
			require.Equal(t, all, l.Items(), "a leader knows all that was there before")
			require.Equal(t, "lif_a.7", l.Seen())
			require.False(t, l.Since().IsZero())
			require.Equal(t, Ended, (<-l.Committed()).Kind, "what stands behind the snapshot comes again")

			_, err = open(start(), ids.New("mem"), 1, quick)
			require.ErrorIs(t, err, ErrMember)
		})
	}
}

func TestLog_TheAddressStays(t *testing.T) {
	server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
	for range 10 {
		l := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
		is := l.raft.GetConfiguration()
		require.NoError(t, is.Error())
		require.Equal(t, []raft.Server{{ID: raft.ServerID(member), Address: raft.ServerAddress(member)}}, is.Configuration().Servers)
		last, err := l.stores.LastIndex()
		require.NoError(t, err)
		for i := uint64(1); i <= last; i++ {
			var e raft.Log
			require.NoError(t, l.stores.GetLog(i, &e))
			require.Equal(t, i == 1, e.Type == raft.LogConfiguration, "it was written once")
		}
		l.Close()
	}
}

// The process that begins a new round is killed at each of its writes. The next one always gets a log that lives, and that has the last count
// of the round before.
func TestLog_ANewRound(t *testing.T) {
	for _, short := range []bool{false, true} {
		for n := 0; ; n++ {
			server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
			l := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
			says(t, l, taken(ids.New("run")), true)
			says(t, l, Entry{Kind: Seen, Seen: "lif_a.9"}, true)
			if short {
				require.NoError(t, l.raft.Snapshot().Error())
			}
			l.Close()

			dies, err := raftstore.Open(t.Context(), server.Pod().Dies(n, false), testkit.Clock(began), 3, time.Millisecond)
			whole := false
			if err == nil {
				if l, err := open(dies, member, 3, quick); err == nil {
					go func() {
						for range l.Committed() {
						}
					}()
					for whole = false; !whole; time.Sleep(time.Millisecond) {
						select {
						case <-l.Lost():
						default:
							whole = l.IsLeader()
							continue
						}
						break
					}
					l.Close()
				}
			}
			l = leads(t, begins(t, stored(t, server.Pod(), 3), member, 3))
			require.Equal(t, "lif_a.9", l.Seen())
			require.Empty(t, l.Items())
			require.EqualValues(t, 3, l.Round())
			l.Close()
			_, err = raftstore.Open(t.Context(), server.Pod(), testkit.Clock(began), 2, time.Millisecond)
			require.ErrorIs(t, err, raftstore.ErrRound)
			if whole {
				require.Greater(t, n, 6)
				break
			}
		}
	}
}

// The process ends when the new round has begun, and before the count stands in the new log. Then the round is raised once more.
func TestLog_TwoNewRounds(t *testing.T) {
	server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
	l := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
	says(t, l, Entry{Kind: Seen, Seen: "lif_a.9"}, true)
	l.Close()
	s := stored(t, server.Pod(), 2)
	seen, err := lastSeen(s)
	require.NoError(t, err)
	require.NoError(t, s.Reset(2, []byte(seen)))
	s.Close()
	l = leads(t, begins(t, stored(t, server.Pod(), 3), member, 3))
	require.Equal(t, "lif_a.9", l.Seen())

	_, err = open(Memory(3), member, 2, quick)
	require.ErrorIs(t, err, raftstore.ErrRound)
}

// The log is closed while an entry is written and not applied yet. The library gives no answer then.
func TestLog_ClosedWhileItProposes(t *testing.T) {
	l := leads(t, begins(t, Memory(1), ids.New("mem"), 1))
	before, err := l.stores.LastIndex()
	require.NoError(t, err)
	l.machine.mu.Lock()
	got, closed := make(chan error, 1), make(chan struct{})
	go func() {
		_, err := l.Propose(taken(ids.New("run")))
		got <- err
	}()
	require.Eventually(t, func() bool {
		last, err := l.stores.LastIndex()
		return err == nil && last > before
	}, time.Minute, time.Millisecond)
	go func() {
		l.Close()
		close(closed)
	}()
	select {
	case err := <-got:
		require.ErrorIs(t, err, ErrDoubt)
	case <-time.After(time.Minute):
		t.Error("no answer")
	}
	l.machine.mu.Unlock()
	<-closed
}

// The first process of a new installation is killed at each of its writes.
func TestLog_TheFirstStart(t *testing.T) {
	for n := range 6 {
		server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
		if s, err := raftstore.Open(t.Context(), server.Pod().Dies(n, true), testkit.Clock(began), 1, time.Millisecond); err == nil {
			if l, err := open(s, member, 1, quick); err == nil {
				<-l.Lost()
				l.Close()
			}
		}
		l := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
		says(t, l, taken(ids.New("run")), true)
	}
}

// A process is killed over and over while it places runs. Each run is placed once, and what was confirmed stands.
func TestLog_KilledWhileItPlaces(t *testing.T) {
	server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
	runs := make([]string, 40)
	for i := range runs {
		runs[i] = ids.New("run")
	}
	confirmed := map[string]uint64{}
	kills := 0
	for done := false; !done; {
		p := server.Pod()
		s := stored(t, p, 1)
		l, err := open(s, member, 1, quick)
		require.NoError(t, err)
		placed := map[string]int{}
		over := make(chan struct{})
		go func() {
			defer close(over)
			for a := range l.Committed() {
				if a.Kind == Placed && a.Took {
					placed[a.Run]++
				}
			}
		}()
		leads(t, l)
		p.Dies(9+kills%5, kills%2 == 0)
		known := map[string]Item{}
		for _, i := range l.Items() {
			known[i.ID] = i
		}
		for run, at := range confirmed {
			require.Equal(t, at, known[run].Position)
		}
		done = true
		for _, run := range runs {
			if known[run].State == Placed {
				continue
			}
			if known[run].ID == "" {
				_, err = l.Propose(taken(run))
			}
			var a Applied
			if err == nil {
				a, err = l.Propose(Entry{Kind: Placed, Run: run, Member: member})
			}
			if err != nil {
				require.True(t, errors.Is(err, ErrDoubt) || errors.Is(err, ErrNotLeader), fmt.Sprint(err))
				<-l.Lost()
				kills++
				done = false
				break
			}
			require.True(t, a.Took)
			confirmed[run] = a.At
		}
		l.Close()
		<-over
		for run, times := range placed {
			require.Equal(t, 1, times, run)
		}
	}
	require.Greater(t, kills, 5)
	l := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
	require.Len(t, l.Items(), len(runs))
}

// Two processes of one cluster keep the log at once. The one before notices at its next word and brings nothing in.
func TestLog_TwoProcesses(t *testing.T) {
	server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
	first := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
	one, two := ids.New("run"), ids.New("run")
	says(t, first, taken(one), true)
	second := leads(t, begins(t, stored(t, server.Pod(), 1), member, 1))
	_, err := first.Propose(Entry{Kind: Placed, Run: one, Member: member})
	require.ErrorIs(t, err, ErrDoubt)
	<-first.Lost()
	first.Close()
	says(t, second, taken(two), true)
	says(t, second, Entry{Kind: Placed, Run: one, Member: member}, true)
	second.Close()
	require.Len(t, leads(t, begins(t, stored(t, server.Pod(), 1), member, 1)).Items(), 2)
}
