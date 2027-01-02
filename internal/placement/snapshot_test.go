package placement

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// history is a log of n entries about a few runs at a time, over some days. Some of its words come twice or too late.
func history(t *testing.T, r *rand.Rand, n int) (out []*raft.Log) {
	t.Helper()
	at, m := began, newMachine()
	member := ids.New("mem")
	for i := range n {
		at = at.Add(time.Duration(r.IntN(40)) * time.Minute)
		e := taken(ids.New("run"))
		if all := m.all(); len(all) > 0 && r.IntN(5) > 0 {
			of := all[max(0, len(all)-1-r.IntN(8))]
			e = []Entry{{Kind: Placed, Run: of.ID, Member: member}, {Kind: Ended, Run: of.ID, Position: of.Position},
				{Kind: Lost, Run: of.ID, Position: of.Position, Contact: &began}, {Kind: Told, Run: of.ID}, {Kind: Seen, Seen: fmt.Sprint("lif_a.", i)}, taken(of.ID),
				{Kind: Patience, Seconds: int64(1 + r.IntN(3))}, {Kind: Settled, Seconds: int64(1 + r.IntN(3))}}[r.IntN(8)]
		}
		b, err := json.Marshal(e)
		require.NoError(t, err)
		l := &raft.Log{Index: uint64(i + 2), Term: 1, Data: b, AppendedAt: at}
		m.Apply(l)
		out = append(out, l)
	}
	return out
}

// A state from a snapshot and the entries behind it is the same as one from the whole log, wherever the snapshot was taken.
func TestMachine_ASnapshotAndTheRest(t *testing.T) {
	log := history(t, rand.New(rand.NewPCG(1, 2)), 600)
	whole := newMachine()
	for _, l := range log {
		whole.Apply(l)
	}
	kinds := map[Kind]int{}
	for _, i := range whole.all() {
		kinds[i.State]++
	}
	require.Len(t, kinds, 4, "runs that wait, have a place, ended and were lost: %v", kinds)

	text := func(m *machine) string {
		b, err := json.Marshal(m.state)
		require.NoError(t, err)
		return string(b)
	}
	first := newMachine()
	for cut := range len(log) + 1 {
		shot, err := first.Snapshot()
		require.NoError(t, err)
		second := newMachine()
		require.NoError(t, second.Restore(io.NopCloser(bytes.NewReader(shot.(snapshot)))))
		for _, l := range log[cut:] {
			second.Apply(l)
		}
		require.Equal(t, whole.all(), second.all(), "cut at %d", cut)
		require.Equal(t, text(whole), text(second), "cut at %d", cut)
		if cut < len(log) {
			first.Apply(log[cut])
		}
	}
}

// Ten thousand entries leave a bounded number of objects, and the next process reads them soon from a server that takes its time.
func TestLog_TenThousandEntries(t *testing.T) {
	server, member := kubetest.New(t, testkit.Clock(began)), ids.New("mem")
	l, err := open(stored(t, server.Pod(), 1), member, 1, func(c *config) {
		quick(c)
		require.EqualValues(t, 1000, c.SnapshotThreshold)
		require.EqualValues(t, 256, c.TrailingLogs)
		c.SnapshotInterval = 5 * time.Millisecond
	})
	require.NoError(t, err)
	t.Cleanup(l.Close)
	go func() {
		for range l.Committed() {
		}
	}()
	leads(t, l)

	const runs, side = 2500, 10
	most := 0
	watched, over := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-over:
				return
			case <-time.After(5 * time.Millisecond):
				most = max(most, len(server.Names()))
			}
		}
	}()
	var failed atomic.Value
	var wait sync.WaitGroup
	for range side {
		wait.Go(func() {
			for range runs / side {
				run := ids.New("run")
				var at uint64
				for _, e := range []Entry{taken(run), {Kind: Placed, Run: run, Member: member}, {Kind: Ended, Run: run}, {Kind: Told, Run: run}} {
					if e.Kind == Ended {
						e.Position = at
					}
					a, err := l.Propose(e)
					if err != nil || !a.Took {
						failed.Store(fmt.Sprint(e.Kind, " ", err))
						return
					}
					at = a.At
				}
			}
		})
	}
	wait.Wait()
	close(over)
	<-watched
	require.Nil(t, failed.Load())
	last, err := l.stores.LastIndex()
	require.NoError(t, err)
	require.Greater(t, last, uint64(4*runs))
	require.Less(t, most, 3*snapshotAfter, "the objects at any moment")
	require.Eventually(t, func() bool {
		first, err := l.stores.FirstIndex()
		return err == nil && last-first < snapshotAfter+trailing
	}, 10*time.Second, 5*time.Millisecond)
	l.Close()

	slow := server.Pod()
	slow.Before(func(*http.Request) { time.Sleep(20 * time.Millisecond) })
	start := time.Now()
	s, err := raftstore.Open(t.Context(), slow, testkit.Clock(began), 1, time.Minute)
	require.NoError(t, err)
	next := leads(t, begins(t, s, member, 1))
	took := time.Since(start)
	require.Less(t, took, 10*time.Second)
	require.Len(t, next.Items(), runs)
	t.Logf("%d objects at most, %d at the end, a start in %s", most, len(server.Names()), took)
}

// The process dies between the pieces of a snapshot. The one before it still counts, and a sweep takes the pieces away.
func TestLog_KilledWhileItWritesASnapshot(t *testing.T) {
	c := testkit.Clock(began)
	server, member := kubetest.New(t, c), ids.New("mem")
	p := server.Pod()
	l := leads(t, begins(t, stored(t, p, 1), member, 1))
	run := taken(ids.New("run"))
	says(t, l, run, true)
	require.NoError(t, l.raft.Snapshot().Error())
	kept, err := l.stores.List()
	require.NoError(t, err)
	// So many runs that the state needs more than one piece.
	var wait sync.WaitGroup
	for range 3000 {
		wait.Go(func() {
			e := taken(ids.New("run"))
			e.Take.Where = []string{strings.Repeat("w", 200)}
			_, _ = l.Propose(e)
		})
	}
	wait.Wait()
	items := l.Items()
	require.Len(t, items, 3001)
	before := len(server.Names())
	p.Dies(1, false)
	require.Error(t, l.raft.Snapshot().Error())
	require.Len(t, server.Names(), before+1, "one piece came through")
	l.Close()

	s, err := raftstore.Open(t.Context(), server.Pod(), c, 1, time.Minute)
	require.NoError(t, err)
	still, err := s.List()
	require.NoError(t, err)
	require.Equal(t, kept, still)
	next, err := open(s, member, 1, func(c *config) {
		quick(c)
		c.sweepEvery = time.Millisecond
	})
	require.NoError(t, err)
	t.Cleanup(next.Close)
	go func() {
		for range next.Committed() {
		}
	}()
	leads(t, next)
	require.Equal(t, items, next.Items())
	left := len(server.Names())
	c.Add(time.Hour)
	require.Eventually(t, func() bool { return len(server.Names()) == left-1 }, 10*time.Second, time.Millisecond)
	require.Equal(t, items, next.Items())
}
