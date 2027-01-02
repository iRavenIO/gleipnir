package controller

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// trio is a leader and two members of other clusters, in one process and on one clock.
type trio struct {
	t      *testing.T
	clock  *testkit.FakeClock
	log    *placement.Log
	leader *leading
	self   string
	all    []string
	at     map[string]*patience
	runs   map[string]place
}

func newTrio(t *testing.T) *trio {
	t.Helper()
	g := &trio{t: t, clock: testkit.Clock(time.Date(2027, 1, 2, 8, 0, 0, 0, time.UTC)), self: ids.New("mem"), at: map[string]*patience{}, runs: map[string]place{}}
	var err error
	g.log, err = placement.Open(placement.Memory(1), g.self, 1)
	require.NoError(t, err)
	t.Cleanup(g.log.Close)
	go func() {
		for range g.log.Committed() {
		}
	}()
	require.Eventually(t, g.log.IsLeader, time.Minute, time.Millisecond)
	g.all = []string{g.self, ids.New("mem"), ids.New("mem")}
	for _, m := range g.all {
		g.at[m] = &patience{}
		run := ids.New("run")
		_, err := g.log.Propose(placement.Entry{Kind: placement.Taken, Take: &placement.Run{ID: run, Owner: space, Level: domain.LevelNormal}})
		require.NoError(t, err)
		a, err := g.log.Propose(placement.Entry{Kind: placement.Placed, Run: run, Member: m})
		require.NoError(t, err)
		g.runs[m] = place{run, domain.PlaceNumber{Round: 1, Position: int64(a.At)}.String()}
	}
	g.leads(UsualPatience)
	return g
}

// leads is a new process of the leader, with a patience that was set.
func (g *trio) leads(set time.Duration) {
	g.leader = &leading{log: g.log, set: set}
	g.watch()
}

func (g *trio) watch() {
	g.t.Helper()
	require.NoError(g.t, g.leader.watch(g.clock.Now(), g.self, g.all))
}

// reports is a report of a member. Without arrives the answer is thrown away.
func (g *trio) reports(m string, arrives bool) Answer {
	g.t.Helper()
	a, err := g.leader.report(Report{Member: m, Runs: []Here{{g.runs[m], Started}}, Patience: g.at[m].heard}, g.clock.Now())
	require.NoError(g.t, err)
	if arrives {
		g.at[m].took(g.clock.Now(), a)
	}
	return a
}

func (g *trio) item(m string) placement.Item {
	for _, i := range g.log.Items() {
		if i.ID == g.runs[m].Run {
			return i
		}
	}
	return placement.Item{}
}

// pass lets time go by, and everybody but the silent one reports. It gives when the silent one ended its runs and when the leader gave them up.
func (g *trio) pass(silent string) (ended, lost time.Duration) {
	g.t.Helper()
	start := g.clock.Now()
	for range 5 * 60 {
		g.clock.Add(time.Minute)
		for _, m := range g.all {
			if m != silent {
				require.Empty(g.t, g.reports(m, true).Stop)
			}
		}
		g.watch()
		now := g.clock.Now()
		if ended == 0 && g.at[silent].over(now) {
			ended = now.Sub(start)
		}
		if lost == 0 && g.item(silent).State == placement.Lost {
			lost = now.Sub(start)
		}
	}
	return ended, lost
}

func TestPatience_AMemberThatIsSilent(t *testing.T) {
	g := newTrio(t)
	quiet, other := g.all[1], g.all[2]
	for _, m := range g.all {
		a := g.reports(m, true)
		require.Equal(t, []place{g.runs[m]}, a.Keep)
		require.True(t, a.Settled)
	}
	last := g.clock.Now()
	require.True(t, g.at[quiet].mayMake(g.runs[quiet], last.Add(89*time.Second)))
	require.False(t, g.at[quiet].mayMake(g.runs[quiet], last.Add(90*time.Second)))
	require.False(t, g.at[quiet].mayMake(g.runs[other], last))
	require.False(t, g.at[quiet].mayMake(place{g.runs[quiet].Run, "1.99"}, last))

	ended, lost := g.pass(quiet)
	require.Equal(t, 2*time.Hour, ended)
	require.Equal(t, 2*time.Hour+10*time.Minute, lost)
	require.True(t, last.Equal(*g.item(quiet).Contact))
	require.Equal(t, placement.Placed, g.item(other).State)
	require.Equal(t, placement.Placed, g.item(g.self).State)

	a := g.reports(quiet, true)
	require.Equal(t, []place{g.runs[quiet]}, a.Stop, "it comes back")
	require.Empty(t, a.Keep)
	_, err := g.log.Propose(placement.Entry{Kind: placement.Placed, Run: g.runs[quiet].Run, Member: other})
	require.NoError(t, err)
	require.Equal(t, placement.Lost, g.item(quiet).State, "nobody gets a run that was lost")
}

// A new leader does not know when a member was heard last. It counts from its own election.
func TestPatience_ANewLeader(t *testing.T) {
	g := newTrio(t)
	quiet := g.all[1]
	g.reports(quiet, true)
	g.clock.Add(time.Hour)
	g.leads(UsualPatience)
	elected := g.clock.Now()
	ended, lost := g.pass(quiet)
	require.Equal(t, time.Hour, ended)
	require.Equal(t, 2*time.Hour+10*time.Minute, lost)
	require.True(t, elected.Equal(*g.item(quiet).Contact))
}

func TestPatience_Changed(t *testing.T) {
	for name, c := range map[string]struct {
		set                 time.Duration
		heard               bool
		wantEnded, wantLost time.Duration
	}{
		"lowered, and the word is thrown away": {time.Hour, false, 2 * time.Hour, 2*time.Hour + 10*time.Minute},
		"lowered and heard, not confirmed":     {time.Hour, true, time.Hour, 2*time.Hour + 10*time.Minute},
		"raised, and the word is thrown away":  {3 * time.Hour, false, 2 * time.Hour, 3*time.Hour + 10*time.Minute},
		"raised and heard, not confirmed":      {3 * time.Hour, true, 2 * time.Hour, 3*time.Hour + 10*time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTrio(t)
			quiet := g.all[1]
			for _, m := range g.all {
				g.reports(m, true)
			}
			// The leader is another process from here on. What it must know of the old value is in the log.
			g.leads(c.set)
			require.False(t, g.reports(quiet, c.heard).Settled)
			g.leads(c.set)
			ended, lost := g.pass(quiet)
			require.Equal(t, c.wantEnded, ended)
			require.Equal(t, c.wantLost, lost)
		})
	}
	t.Run("everybody confirms", func(t *testing.T) {
		g := newTrio(t)
		for _, set := range []time.Duration{2 * time.Hour, time.Hour, 3 * time.Hour} {
			g.leads(set)
			for range 3 {
				for _, m := range g.all {
					g.reports(m, true)
				}
				g.watch()
			}
			now, before := g.log.Patience()
			require.Equal(t, set, now)
			require.Zero(t, before)
			for _, m := range g.all {
				require.Equal(t, set, g.at[m].inUse)
			}
		}
	})
}

// cutOffBench is a member with one run whose leader is elsewhere.
type cutOffBench struct {
	*bench
	leader bool
	seen   []Report
}

const memberAt = "/apis/gleipnir.iraven.io/v1alpha1/namespaces/test/members/gleipnir"

// pod is a new one that speaks for the cluster.
func (b *cutOffBench) pod() *Controller {
	c := &Controller{Member: "mem_a", Home: "test", Room: 5, Work: b.copyOf(b.server.Pod()),
		API: &Installation{Address: "http://127.0.0.1:1", HTTP: &http.Client{Timeout: time.Second}}}
	c.ask = func(_ context.Context, r Report) (Answer, error) {
		if !b.leader {
			return Answer{}, errNoLeader
		}
		b.seen = append(b.seen, r)
		a := Answer{Patience: UsualPatience, Settled: true}
		for _, h := range r.Runs {
			a.Keep = append(a.Keep, h.place)
		}
		return a, nil
	}
	return c
}

func (b *cutOffBench) stop() string {
	s, _ := b.server.Read(assigned + NameOf(b.run))["spec"].(fields)["stop"].(string)
	return s
}

// The installation is away, so that a turn has errors, which are not what is looked at here.
func turns(t *testing.T, c *Controller) { _ = c.Turn(t.Context()) }

func TestCutOff_TheNextPodGoesOnCounting(t *testing.T) {
	b := &cutOffBench{bench: newBench(t, nil), leader: true}
	b.server.Set(memberAt, fields{"metadata": fields{"name": MemberName}, "spec": fields{}})
	first := b.pod()
	turns(t, first)
	turns(t, first)
	require.NotNil(t, b.base())
	require.Zero(t, b.seen[0].Patience)
	require.Equal(t, UsualPatience, b.seen[len(b.seen)-1].Patience, "it confirms what its cluster keeps")
	last := b.clock.Now()
	b.leader = false
	for b.clock.Now().Sub(last) < time.Hour {
		b.clock.Add(time.Minute)
		turns(t, first)
	}
	second := b.pod()
	for b.clock.Now().Sub(last) < 2*time.Hour-time.Minute {
		b.clock.Add(time.Minute)
		turns(t, second)
		require.Empty(t, b.stop())
	}
	b.clock.Add(time.Minute)
	turns(t, second)
	require.Equal(t, cutOffCause, b.stop())
	turns(t, second)
	require.Equal(t, true, b.base()["spec"].(fields)["stop"])
}

func TestCutOff_TheOnlyVoterHasNoPatience(t *testing.T) {
	b := &cutOffBench{bench: newBench(t, nil), leader: true}
	b.server.Set(memberAt, fields{"metadata": fields{"name": MemberName}, "spec": fields{}})
	turns(t, b.pod())
	b.leader = false
	b.clock.Add(3 * time.Hour)
	c := b.pod()
	c.Standing = Standing{Alone: true}
	c.Stores = func(context.Context, uint64) (placement.Stores, error) { return nil, context.Canceled }
	turns(t, c)
	require.Empty(t, b.stop())
}

// The leader's word is looked at after the token is there, and the create has no second token.
func TestMake_OnlyWithTheWordOfTheLeader(t *testing.T) {
	asked := func(b *bench, before func(r *http.Request)) *Controller {
		p := b.server.Pod()
		p.Before(before)
		c := &Controller{Member: "mem_a", Work: b.copyOf(p)}
		c.Work.Keep = c.keeps
		c.patience.took(b.clock.Now(), Answer{Patience: UsualPatience, Settled: true, Keep: []place{{b.run, "2.17"}}})
		return c
	}
	step := func(t *testing.T, b *bench, c *Controller) {
		t.Helper()
		_, err := c.Work.Step(t.Context(), space, b.run)
		require.NoError(t, err)
	}
	t.Run("the cluster is slow with the token", func(t *testing.T) {
		b := newBench(t, nil)
		c := asked(b, func(r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/token") {
				b.clock.Add(keepFor)
			}
		})
		step(t, b, c)
		require.Nil(t, b.base())
		c.patience.took(b.clock.Now(), Answer{Patience: UsualPatience, Settled: true, Keep: []place{{b.run, "2.17"}}})
		step(t, b, c)
		require.NotNil(t, b.base())
		require.Equal(t, 1, b.server.Issued())
	})
	t.Run("the leader keeps another placement", func(t *testing.T) {
		b := newBench(t, nil)
		c := asked(b, func(*http.Request) {})
		c.patience.took(b.clock.Now(), Answer{Patience: UsualPatience, Keep: []place{{b.run, "2.18"}}})
		step(t, b, c)
		require.Nil(t, b.base())
	})
	// held is a process that stands still between its look at the word of the leader and the create.
	held := func(b *bench, c *Controller, d time.Duration) {
		c.Work.Keep = func(run, number string) bool {
			ok := c.keeps(run, number)
			b.clock.Add(d)
			return ok
		}
	}
	for _, d := range []time.Duration{5 * time.Minute, 9 * time.Minute} {
		t.Run("the process is held behind the look for "+d.String(), func(t *testing.T) {
			b, made := newBench(t, nil), 0
			c := asked(b, func(r *http.Request) {
				if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/runs") {
					made++
				}
			})
			held(b, c, d)
			step(t, b, c)
			require.NotNil(t, b.base())
			require.Equal(t, 1, b.server.Issued(), "the create has the token from before the look")
			// The run was made long before anybody can have called it lost.
			require.Less(t, b.clock.Now().Sub(c.patience.answered), UsualPatience+lostLater)
			step(t, b, c)
			require.Equal(t, 1, made)
		})
	}
	t.Run("the process is held for longer than the token holds", func(t *testing.T) {
		b := newBench(t, nil)
		c := asked(b, func(*http.Request) {})
		held(b, c, 11*time.Minute)
		_, err := c.Work.Step(t.Context(), space, b.run)
		require.Error(t, err)
		require.Nil(t, b.base())
		require.Equal(t, 1, b.server.Issued())
	})
}

// What an administrator signed counts before the setting of the cluster.
func TestPatience_OfTheList(t *testing.T) {
	c := &Controller{}
	require.Equal(t, UsualPatience, c.leads().set)
	c.Patience = time.Hour
	require.Equal(t, time.Hour, c.leads().set)
	c.list = &members.List{}
	require.Equal(t, time.Hour, c.leads().set)
	c.list.Patience = 5400
	require.Equal(t, 90*time.Minute, c.leads().set)
}
