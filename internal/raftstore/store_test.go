package raftstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// soon is a patience for tests whose calls get no answer.
const soon = time.Millisecond

var began = time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)

func opened(t *testing.T, server *kubetest.Server, p *kubetest.Pod, round uint64) *Store {
	t.Helper()
	s, err := Open(t.Context(), p, server.Clock, round, time.Minute)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	return s
}

func entries(from, to uint64, size int) (out []*raft.Log) {
	for i := from; i <= to; i++ {
		out = append(out, &raft.Log{Index: i, Term: 1 + i/10, Type: raft.LogCommand, Data: bytes.Repeat([]byte{byte(i)}, size), Extensions: []byte("x"), AppendedAt: began})
	}
	return out
}

// has says that the log holds exactly these positions, each with what was written there.
func has(t *testing.T, s raft.LogStore, from, to uint64, size int) {
	t.Helper()
	first, err := s.FirstIndex()
	require.NoError(t, err)
	last, err := s.LastIndex()
	require.NoError(t, err)
	require.Equal(t, [2]uint64{from, to}, [2]uint64{first, last})
	var l raft.Log
	require.ErrorIs(t, s.GetLog(to+1, &l), raft.ErrLogNotFound)
	if from == 0 {
		return
	}
	require.ErrorIs(t, s.GetLog(from-1, &l), raft.ErrLogNotFound)
	for _, want := range entries(from, to, size) {
		require.NoError(t, s.GetLog(want.Index, &l))
		require.True(t, want.AppendedAt.Equal(l.AppendedAt))
		l.AppendedAt = want.AppendedAt
		require.Equal(t, *want, l)
	}
}

type stores interface {
	raft.LogStore
	raft.StableStore
}

// kinds runs a test for a store of the library, which shows that the test is right, and for ours. again gives the store as the next process
// finds it.
func kinds(t *testing.T, test func(t *testing.T, s stores, again func() stores)) {
	t.Run("of the library", func(t *testing.T) {
		s := raft.NewInmemStore()
		test(t, s, func() stores { return s })
	})
	t.Run("ours", func(t *testing.T) {
		server := kubetest.New(t, testkit.Clock(began))
		test(t, opened(t, server, server.Pod(), 1), func() stores { return opened(t, server, server.Pod(), 1) })
	})
}

func TestLogStore(t *testing.T) {
	kinds(t, func(t *testing.T, s stores, again func() stores) {
		has(t, s, 0, 0, 0)
		require.NoError(t, s.DeleteRange(1, 5))
		require.NoError(t, s.StoreLogs(nil))
		require.NoError(t, s.StoreLog(entries(5, 5, 3)[0]))
		require.NoError(t, s.StoreLogs(entries(6, 20, 3)))
		has(t, s, 5, 20, 3)
		s = again()
		has(t, s, 5, 20, 3)
		require.NoError(t, s.DeleteRange(18, 20))
		has(t, s, 5, 17, 3)
		require.NoError(t, s.DeleteRange(5, 9))
		has(t, s, 10, 17, 3)
		s = again()
		has(t, s, 10, 17, 3)
		require.NoError(t, s.StoreLogs(entries(18, 19, 3)))
		s = again()
		has(t, s, 10, 19, 3)
		require.NoError(t, s.DeleteRange(10, 19))
		has(t, s, 0, 0, 0)
		s = again()
		has(t, s, 0, 0, 0)
		require.NoError(t, s.StoreLogs(entries(40, 41, 3)))
		has(t, again(), 40, 41, 3)
	})
}

func TestStableStore(t *testing.T) {
	kinds(t, func(t *testing.T, s stores, again func() stores) {
		n, err := s.GetUint64([]byte("term"))
		require.NoError(t, err)
		require.Zero(t, n)
		b, err := s.Get([]byte("vote"))
		if err != nil {
			require.EqualError(t, err, "not found", "the only error that the library takes for a missing value")
		}
		require.Empty(t, b)
		require.NoError(t, s.SetUint64([]byte("term"), 1<<63+7))
		require.NoError(t, s.Set([]byte("vote"), []byte("me")))
		require.NoError(t, s.Set([]byte("vote"), []byte("you")))
		for _, s := range []stores{s, again()} {
			n, err = s.GetUint64([]byte("term"))
			require.NoError(t, err)
			require.Equal(t, uint64(1<<63+7), n)
			b, err = s.Get([]byte("vote"))
			require.NoError(t, err)
			require.Equal(t, "you", string(b))
		}
	})
}

func snap(t *testing.T, s raft.SnapshotStore, index uint64, data string) string {
	t.Helper()
	servers := raft.Configuration{Servers: []raft.Server{{ID: "a", Address: "at-a"}}}
	_, way := raft.NewInmemTransport("at-a")
	k, err := s.Create(1, index, 3, servers, 2, way)
	require.NoError(t, err)
	for part := range slices.Chunk([]byte(data), 100_000) {
		n, err := k.Write(part)
		require.NoError(t, err)
		require.Equal(t, len(part), n)
	}
	require.NoError(t, k.Close())
	return k.ID()
}

func reads(t *testing.T, s raft.SnapshotStore, id, data string) {
	t.Helper()
	m, r, err := s.Open(id)
	require.NoError(t, err)
	b, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, data, string(b))
	require.EqualValues(t, len(data), m.Size)
	require.Equal(t, raft.Configuration{Servers: []raft.Server{{ID: "a", Address: "at-a"}}}, m.Configuration)
	require.EqualValues(t, 2, m.ConfigurationIndex)
	require.EqualValues(t, 3, m.Term)
}

func TestSnapshotStore(t *testing.T) {
	big := strings.Repeat("0123456789", 130_000)
	server := kubetest.New(t, testkit.Clock(began))
	ours := opened(t, server, server.Pod(), 1)
	for name, s := range map[string]raft.SnapshotStore{"of the library": raft.NewInmemSnapshotStore(), "ours": ours} {
		t.Run(name, func(t *testing.T) {
			all, err := s.List()
			require.NoError(t, err)
			require.Empty(t, all)
			_, _, err = s.Open("none")
			require.Error(t, err)
			for index, data := range []string{"", "small", big} {
				id := snap(t, s, uint64(index+1), data)
				all, err := s.List()
				require.NoError(t, err)
				require.Equal(t, id, all[0].ID, "the newest first")
				require.EqualValues(t, index+1, all[0].Index)
				reads(t, s, id, data)
			}
		})
	}
	all, err := ours.List()
	require.NoError(t, err)
	require.Len(t, all, 2)
	require.Len(t, server.Names(), 1+1+3, "the head, the small one and three pieces of the big one")

	k, err := ours.Create(1, 9, 3, raft.Configuration{}, 0, nil)
	require.NoError(t, err)
	_, err = k.Write([]byte(big))
	require.NoError(t, err)
	next := opened(t, server, server.Pod(), 1)
	all, err = next.List()
	require.NoError(t, err)
	require.Len(t, all, 2, "one that is not closed does not count")
	reads(t, next, all[0].ID, big)
	require.ErrorIs(t, k.Close(), ErrLost)

	k, err = next.Create(1, 9, 3, raft.Configuration{}, 0, nil)
	require.NoError(t, err)
	_, err = k.Write([]byte(big))
	require.NoError(t, err)
	require.NoError(t, k.Cancel())
	require.NoError(t, k.Close())
	require.NoError(t, next.StoreLog(entries(1, 1, 1)[0]))
	require.Len(t, next.kept(), 1+1+3)
	require.Len(t, server.Names(), 1+5+3, "three pieces of the process before are left for a sweep")
	require.Empty(t, next.loose)
}

// kept gives the objects that the head names.
func (s *Store) kept() map[part]bool {
	out := map[part]bool{}
	s.head.named(out)
	return out
}

// The library may take more than one snapshot at one position, and opens each when it is closed.
func TestSnapshotStore_ManyAtOnePosition(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	s := opened(t, server, server.Pod(), 1)
	for _, data := range []string{"one", "two", "three", "four"} {
		reads(t, s, snap(t, s, 7, data), data)
	}
	require.Len(t, server.Names(), 3)
}

// What the library asks of its own stores for snapshots, asked of one of them and of ours.
func TestSnapshotStore_AsTheLibraryTestsIts(t *testing.T) {
	files, err := raft.NewFileSnapshotStore(t.TempDir(), snapshots, io.Discard)
	require.NoError(t, err)
	server := kubetest.New(t, testkit.Clock(began))
	_, way := raft.NewInmemTransport("a")
	for name, s := range map[string]raft.SnapshotStore{"of the library": files, "ours": opened(t, server, server.Pod(), 1)} {
		t.Run(name, func(t *testing.T) {
			k, err := s.Create(1, 10, 3, raft.Configuration{}, 0, way)
			require.NoError(t, err)
			all, err := s.List()
			require.NoError(t, err)
			require.Empty(t, all, "one that is not closed is not named")
			require.NoError(t, k.Cancel())
			all, err = s.List()
			require.NoError(t, err)
			require.Empty(t, all)

			for _, at := range [][2]uint64{{130350, 5}, {204917, 36}, {204918, 36}} {
				k, err := s.Create(1, at[0], at[1], raft.Configuration{}, 0, way)
				require.NoError(t, err)
				_, err = fmt.Fprint(k, at)
				require.NoError(t, err)
				require.NoError(t, k.Close())
			}
			all, err = s.List()
			require.NoError(t, err)
			require.Len(t, all, 2, "the two newest stay")
			require.Equal(t, [2]uint64{204918, 204917}, [2]uint64{all[0].Index, all[1].Index})

			_, one, err := s.Open(all[0].ID)
			require.NoError(t, err)
			_, two, err := s.Open(all[0].ID)
			require.NoError(t, err)
			for _, r := range []io.ReadCloser{one, two} {
				b, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, "[204918 36]", string(b), "each reader begins at the start")
				require.NoError(t, r.Close())
			}
		})
	}
}

func TestStoreLogs_ManyObjects(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	p := server.Pod()
	s := opened(t, server, p, 1)
	require.NoError(t, s.StoreLogs(entries(1, 30, 100_000)))
	require.Len(t, s.kept(), 10)
	require.Equal(t, 1+10+1, p.Writes(), "one write of the head for all of them")
	require.ErrorIs(t, s.StoreLogs(entries(31, 31, 800_000)), ErrTooLarge)
	require.Error(t, s.StoreLogs(entries(33, 33, 1)), "a gap")
	require.Error(t, s.StoreLogs(entries(30, 31, 1)), "a position that is taken")
	require.Error(t, s.DeleteRange(5, 6), "in the middle")
	require.NoError(t, s.DeleteRange(1, 28))
	s = opened(t, server, server.Pod(), 1)
	has(t, s, 29, 30, 100_000)
	require.Len(t, server.Names(), 2)
}

// state is all that a process can read of the store.
func state(t *testing.T, s *Store) string {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "round %d, carried %q\n", s.Round(), s.Carried())
	for _, key := range []string{"term", "vote"} {
		v, err := s.Get([]byte(key))
		require.NoError(t, err)
		fmt.Fprintf(&b, "%s %q\n", key, v)
	}
	for _, l := range s.log {
		fmt.Fprintf(&b, "%d %d %q\n", l.Index, l.Term, l.Data)
	}
	all, err := s.List()
	require.NoError(t, err)
	for _, m := range all {
		_, r, err := s.Open(m.ID)
		require.NoError(t, err)
		data, err := io.ReadAll(r)
		require.NoError(t, err)
		fmt.Fprintf(&b, "snapshot %s %d %d\n", m.ID, m.Index, len(data))
	}
	return b.String()
}

// steps are what a process does until it dies.
func steps(t *testing.T) []func(s *Store) error {
	shot := func(index uint64) func(s *Store) error {
		return func(s *Store) error {
			k, err := s.Create(1, index, 1, raft.Configuration{}, 0, nil)
			if err != nil {
				return err
			}
			if _, err := k.Write(bytes.Repeat([]byte("s"), partBytes+1)); err != nil {
				_ = k.Cancel()
				return err
			}
			return k.Close()
		}
	}
	return []func(s *Store) error{
		func(s *Store) error { return s.SetUint64([]byte("term"), 1) },
		func(s *Store) error { return s.Set([]byte("vote"), []byte("a")) },
		func(s *Store) error { return s.StoreLogs(entries(1, 6, 2)) },
		func(s *Store) error { return s.StoreLogs(entries(7, 9, 200_000)) },
		func(s *Store) error { return s.DeleteRange(8, 9) },
		func(s *Store) error { return s.StoreLogs(entries(8, 8, 2)) },
		shot(3),
		func(s *Store) error { return s.DeleteRange(1, 3) },
		shot(5), shot(7),
		func(s *Store) error { return s.Reset(2, []byte("seen")) },
		func(s *Store) error { return s.StoreLogs(entries(1, 2, 2)) },
		func(s *Store) error { return s.DeleteRange(1, 2) },
	}
}

// A process is killed at each of its writes, before the write arrives or before its answer comes back. The next one finds all that was
// confirmed, and of the last step all or nothing. Then a sweep leaves only what counts.
func TestKilledAtAnyWrite(t *testing.T) {
	clean := kubetest.New(t, testkit.Clock(began))
	all := clean.Pod()
	s := opened(t, clean, all, 1)
	states := []string{state(t, s)}
	for _, do := range steps(t) {
		require.NoError(t, do(s))
		states = append(states, state(t, s))
	}
	require.Greater(t, all.Writes(), 25)

	for n := range all.Writes() {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d, without an answer %t", n, lost), func(t *testing.T) {
				clk := testkit.Clock(began)
				server := kubetest.New(t, clk)
				done := -1
				if s, err := Open(t.Context(), server.Pod().Dies(n, lost), clk, 1, soon); err == nil {
					done = 0
					for _, do := range steps(t) {
						if do(s) != nil {
							break
						}
						done++
					}
					s.Close()
				}
				next, err := Open(t.Context(), server.Pod(), clk, 1, time.Minute)
				if done >= 10 && err != nil {
					require.ErrorIs(t, err, ErrRound)
					next, err = Open(t.Context(), server.Pod(), clk, 2, time.Minute)
				}
				require.NoError(t, err)
				t.Cleanup(next.Close)
				require.Contains(t, states[max(done, 0):min(done+2, len(states))], state(t, next))

				clk.Add(sweepAfter)
				require.NoError(t, next.Sweep(t.Context()))
				found := state(t, next)
				last := opened(t, server, server.Pod(), 2)
				require.Equal(t, found, state(t, last))
				clk.Add(keepClosed)
				require.NoError(t, last.Sweep(t.Context()))
				require.Len(t, server.Names(), 1+len(last.kept()))
				require.Equal(t, found, state(t, last))
			})
		}
	}
}

// Every other write has its effect but no answer, and the process goes on. All is as if each had one.
func TestLostAnswers(t *testing.T) {
	clean, server := kubetest.New(t, testkit.Clock(began)), kubetest.New(t, testkit.Clock(began))
	want, s := opened(t, clean, clean.Pod(), 1), opened(t, server, server.Pod().Deaf(), 1)
	for i, do := range steps(t) {
		require.NoError(t, do(want))
		require.NoError(t, do(s), i)
		require.Equal(t, state(t, want), state(t, s), i)
	}
	require.Equal(t, state(t, want), state(t, opened(t, server, server.Pod(), 2)))
}

// A Reset ends between the copy of the head and the head. The log goes on, and the next Reset keeps what is in it then.
func TestReset_ASecondTime(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	require.NoError(t, opened(t, server, server.Pod(), 1).StoreLogs(entries(1, 3, 2)))
	s, err := Open(t.Context(), server.Pod().Dies(2, false), server.Clock, 1, soon)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	require.ErrorIs(t, s.Reset(2, nil), ErrLost)
	require.Contains(t, server.Names(), closedName+"1")

	s = opened(t, server, server.Pod(), 1)
	require.NoError(t, s.StoreLogs(entries(4, 5, 2)))
	want := s.kept()
	require.Len(t, want, 2)
	require.NoError(t, s.Reset(2, nil))
	o, err := server.Pod().Get(t.Context(), closedName+"1")
	require.NoError(t, err)
	var closed head
	require.NoError(t, json.Unmarshal(o.Data, &closed))
	got := map[part]bool{}
	closed.named(got)
	require.Equal(t, want, got)
}

func TestSweep_WaitsTenMinutes(t *testing.T) {
	clk := testkit.Clock(began)
	server := kubetest.New(t, clk)
	_, err := opened(t, server, server.Pod(), 1).put([]byte("{}"))
	require.NoError(t, err)
	s := opened(t, server, server.Pod(), 1)
	clk.Add(sweepAfter - time.Second)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, server.Names(), 2)
	clk.Add(time.Second)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, server.Names(), 1)
}

// Somebody deletes the head and nothing else. The log begins anew and meets no object of the one before.
func TestOpen_TheHeadAloneIsGone(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	require.NoError(t, opened(t, server, server.Pod(), 1).StoreLogs(entries(1, 1, 9)))
	require.NoError(t, server.Pod().Delete(t.Context(), headName))
	s := opened(t, server, server.Pod(), 1)
	has(t, s, 0, 0, 0)
	require.NoError(t, s.StoreLogs(entries(1, 1, 2)))
	has(t, opened(t, server, server.Pod(), 1), 1, 1, 2)

	// An object that is there with something else is never taken for ours.
	s = opened(t, server, server.Pod(), 1)
	_, err := server.Pod().Create(t.Context(), kube.Object{Name: part{s.head.Turn, 1}.name(), Kind: kindPart, Data: []byte("other")})
	require.NoError(t, err)
	require.ErrorIs(t, s.StoreLogs(entries(2, 2, 2)), ErrBroken)
	has(t, s, 1, 1, 2)
}

// The head is deleted by hand while a process of a high turn lives that never wrote an entry. The new log counts from a lower turn, and the old
// process takes nothing from it.
func TestSweep_AfterTheHeadWasDeleted(t *testing.T) {
	clk := testkit.Clock(began)
	server := kubetest.New(t, clk)
	require.NoError(t, opened(t, server, server.Pod(), 1).StoreLogs(entries(1, 1, 2)))
	opened(t, server, server.Pod(), 1)
	old := opened(t, server, server.Pod(), 1)
	require.NoError(t, server.Pod().Delete(t.Context(), headName))
	clk.Add(time.Hour)
	require.ErrorIs(t, old.Sweep(t.Context()), ErrLost)
	next := opened(t, server, server.Pod(), 1)
	require.Less(t, next.head.Turn, old.head.Turn)
	require.NoError(t, next.StoreLogs(entries(1, 3, 2)))
	clk.Add(time.Hour)
	require.ErrorIs(t, old.Sweep(t.Context()), ErrLost)
	has(t, opened(t, server, server.Pod(), 1), 1, 3, 2)
}

func TestReset_KeepsTheOldRoundForADay(t *testing.T) {
	clk := testkit.Clock(began)
	server := kubetest.New(t, clk)
	s := opened(t, server, server.Pod(), 1)
	require.NoError(t, s.StoreLogs(entries(1, 6, 2)))
	require.ErrorIs(t, s.Reset(1, nil), ErrRound)
	require.NoError(t, s.Reset(3, []byte("a")))
	has(t, s, 0, 0, 0)
	_, err := Open(t.Context(), server.Pod(), clk, 2, soon)
	require.ErrorIs(t, err, ErrRound)
	require.NoError(t, s.StoreLogs(entries(1, 1, 2)))
	s = opened(t, server, server.Pod(), 9)
	require.EqualValues(t, 3, s.Round())
	require.Equal(t, "a", string(s.Carried()))
	clk.Add(keepClosed - time.Second)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, server.Names(), 4)
	clk.Add(time.Second)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, server.Names(), 2)
	has(t, s, 1, 1, 2)
}

// A process that lost its turn can write nothing that counts, and deletes nothing that the next one wrote.
func TestTheOneBefore(t *testing.T) {
	clk := testkit.Clock(began)
	server := kubetest.New(t, clk)
	first := opened(t, server, server.Pod(), 1)
	require.NoError(t, first.StoreLogs(entries(1, 3, 2)))
	next := opened(t, server, server.Pod(), 1)
	require.NoError(t, next.StoreLogs(entries(4, 5, 2)))
	select {
	case <-first.Lost():
		t.Fatal("it cannot know yet")
	default:
	}
	clk.Add(time.Hour)

	// The next one has written an entry that no head names yet, while the one before sweeps.
	p, err := next.put([]byte("{}"))
	require.NoError(t, err)
	require.ErrorIs(t, first.Sweep(t.Context()), ErrLost)
	require.Contains(t, server.Names(), p.name())

	require.ErrorIs(t, first.SetUint64([]byte("term"), 9), ErrLost)
	<-first.Lost()
	require.ErrorIs(t, first.StoreLogs(entries(4, 4, 7)), ErrLost)
	require.ErrorIs(t, first.DeleteRange(1, 3), ErrLost)
	require.ErrorIs(t, first.Reset(2, nil), ErrLost)
	has(t, next, 1, 5, 2)
	last := opened(t, server, server.Pod(), 1)
	has(t, last, 1, 5, 2)
	n, err := last.GetUint64([]byte("term"))
	require.NoError(t, err)
	require.Zero(t, n)
}

// One that lost its turn ends the round late. The round that the next one closed stays whole.
func TestReset_ByTheOneBefore(t *testing.T) {
	clk := testkit.Clock(began)
	server := kubetest.New(t, clk)
	first := opened(t, server, server.Pod(), 1)
	require.NoError(t, first.StoreLogs(entries(1, 3, 2)))
	next := opened(t, server, server.Pod(), 1)
	require.NoError(t, next.StoreLogs(entries(4, 5, 2)))
	require.NoError(t, next.Reset(2, nil))
	require.ErrorIs(t, first.Reset(2, nil), ErrLost)
	last := opened(t, server, server.Pod(), 2)
	clk.Add(time.Hour)
	require.NoError(t, last.Sweep(t.Context()))
	require.Len(t, server.Names(), 2+2)
}

func TestOpen_TwoAtOnce(t *testing.T) {
	for name, there := range map[string]bool{"a log": true, "no log yet": false} {
		t.Run(name, func(t *testing.T) {
			server := kubetest.New(t, testkit.Clock(began))
			if there {
				require.NoError(t, opened(t, server, server.Pod(), 1).StoreLogs(entries(1, 2, 2)))
			}
			slow := server.Pod()
			var fast *Store
			slow.Before(func(r *http.Request) {
				if r.Method != "GET" && fast == nil {
					fast = opened(t, server, server.Pod(), 1)
				}
			})
			_, err := Open(t.Context(), slow, server.Clock, 1, soon)
			require.ErrorIs(t, err, ErrLost)
			require.NoError(t, fast.StoreLogs(entries(3, 3, 2)))
		})
	}
}

// The one before writes once more between the read and the write of the one that begins. That is no reason to give up.
func TestOpen_WhileTheOneBeforeWrites(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	first := opened(t, server, server.Pod(), 1)
	p := server.Pod()
	wrote := false
	p.Before(func(r *http.Request) {
		if r.Method != "GET" && !wrote {
			wrote = true
			require.NoError(t, first.StoreLogs(entries(1, 2, 2)))
		}
	})
	has(t, opened(t, server, p, 1), 1, 2, 2)
	require.ErrorIs(t, first.StoreLogs(entries(3, 3, 2)), ErrLost)
}

// A write of the head has no answer and arrives after the same was sent again, or after another one speaks.
func TestALateWrite(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	p := server.Pod()
	s := opened(t, server, p, 1)
	arrive := p.Hold()
	require.NoError(t, s.SetUint64([]byte("term"), 4))
	require.NoError(t, s.SetUint64([]byte("term"), 5))
	require.Equal(t, 409, arrive())
	require.NoError(t, s.SetUint64([]byte("term"), 6))

	p = server.Pod()
	s, err := Open(t.Context(), p, server.Clock, 1, 0)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	arrive = p.Hold()
	require.ErrorIs(t, s.SetUint64([]byte("term"), 7), ErrLost, "nobody knows whether it arrives, so this process ends")
	<-s.Lost()
	next := opened(t, server, server.Pod(), 1)
	require.Equal(t, 409, arrive())
	n, err := opened(t, server, server.Pod(), 1).GetUint64([]byte("term"))
	require.NoError(t, err)
	require.EqualValues(t, 6, n)
	require.ErrorIs(t, next.Set([]byte("vote"), nil), ErrLost)
}

func TestOpen_WhatIsMissing(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	s := opened(t, server, server.Pod(), 1)
	require.NoError(t, s.StoreLogs(entries(1, 2, 2)))
	require.NoError(t, server.Pod().Delete(t.Context(), part{1, 1}.name()))
	_, err := Open(t.Context(), server.Pod(), server.Clock, 1, soon)
	require.ErrorIs(t, err, ErrBroken)

	p := server.Pod()
	p.Namespace = "none"
	_, err = Open(t.Context(), p, server.Clock, 1, soon)
	require.ErrorIs(t, err, kube.ErrRefused)
	_, err = Open(t.Context(), server.Pod().Dies(0, false), server.Clock, 1, soon)
	require.ErrorIs(t, err, kube.ErrDoubt)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = Open(gone, server.Pod().Dies(0, false), server.Clock, 1, time.Hour)
	require.ErrorIs(t, err, kube.ErrDoubt)
}

// after calls do when an object was read.
type after struct {
	Objects
	do func(name string)
}

func (a after) Get(ctx context.Context, name string) (kube.Object, error) {
	o, err := a.Objects.Get(ctx, name)
	a.do(name)
	return o, err
}

func TestOpen_GivenUpAtTheEnd(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	require.NoError(t, opened(t, server, server.Pod(), 1).StoreLogs(entries(1, 1, 2)))
	ctx, cancel := context.WithCancel(t.Context())
	_, err := Open(ctx, after{server.Pod(), func(name string) {
		if name != headName {
			cancel()
		}
	}}, server.Clock, 1, soon)
	require.ErrorIs(t, err, context.Canceled)
}

// The library runs on the three stores, dies, and goes on where it was.
func TestTheLibraryOnTheStores(t *testing.T) {
	server := kubetest.New(t, testkit.Clock(began))
	servers := raft.Configuration{Servers: []raft.Server{{ID: "a", Address: "a"}}}
	for turn := range 3 {
		s := opened(t, server, server.Pod(), 1)
		c := raft.DefaultConfig()
		c.LocalID, c.LogOutput, c.TrailingLogs = "a", io.Discard, 2
		c.HeartbeatTimeout, c.ElectionTimeout, c.LeaderLeaseTimeout = 50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond
		_, way := raft.NewInmemTransport("a")
		if turn == 0 {
			require.NoError(t, raft.BootstrapCluster(c, s, s, s, way, servers))
		}
		m := &raft.MockFSM{}
		r, err := raft.NewRaft(c, m, s, s, s, way)
		require.NoError(t, err)
		require.True(t, <-r.LeaderCh())
		require.NoError(t, r.Barrier(0).Error())
		require.Len(t, m.Logs(), turn*20)
		for i := range 20 {
			require.NoError(t, r.Apply(fmt.Appendf(nil, "%d", turn*20+i), 0).Error())
		}
		if turn == 1 {
			require.NoError(t, r.Snapshot().Error())
		}
		require.Equal(t, "0", string(m.Logs()[0]))
		require.NoError(t, r.Shutdown().Error())
	}
}
