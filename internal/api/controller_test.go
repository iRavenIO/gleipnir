package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ctl "github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/odin/pkg/rq"
)

// cluster is the controller of this repository at the API of this package, with a stand-in for the API server of its cluster.
type cluster struct {
	*clusters
	entry  members.Entry
	key    string
	kube   *kubetest.Server
	stores placement.Stores
	now    *ctl.Controller
}

type fields = map[string]any

const space = "owners"

// long is a run with the longest limit: the clock of these tests runs ahead while a leader is elected.
const long = `{"kind":"command","image":"standard","command":["true"],"limits":{"time_seconds":86400}}`

func openCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{clusters: openClusters(t), stores: placement.Memory(0)}
	c.kube = kubetest.New(t, c.clock)
	c.kube.Set("/apis/aviary.iraven.io/v1alpha1/clusterpolicies/aviary",
		fields{"spec": fields{"levels": []any{fields{"name": "container"}}, "images": []any{fields{"name": "standard"}}}})
	c.entry, c.key = c.join()
	c.entry.Vote = true
	c.start()
	return c
}

// start is a new process of the controller. The log and the objects are those of before.
func (c *cluster) start() {
	c.t.Helper()
	c.now = &ctl.Controller{Member: c.entry.ID, Trust: c.handlers.Members.Trust, Room: 2,
		API:    &ctl.Installation{Address: c.url, Key: c.key, HTTP: http.DefaultClient},
		Work:   &ctl.Work{Kube: c.kube.Pod().Client, Clock: c.clock, Name: "controller"},
		Stores: func(context.Context, uint64) (placement.Stores, error) { return c.stores, nil },
		Space:  func(string) string { return space }, Spaces: func() []string { return []string{space} }}
	now := c.now
	c.t.Cleanup(now.Close)
}

// turn is one turn, with the work of the base behind it.
func (c *cluster) turn() {
	c.t.Helper()
	if err := c.now.Turn(c.t.Context()); err != nil {
		c.t.Log(err)
	}
	c.clock.Add(time.Second)
}

// until turns until ok.
func (c *cluster) until(what string, ok func() bool) {
	c.t.Helper()
	require.Eventually(c.t, func() bool { c.turn(); return ok() }, 20*time.Second, 5*time.Millisecond, what)
}

func (c *cluster) in(run, state string) func() bool {
	return func() bool { s, _ := c.state(run); return s == state }
}

const baseRuns = "/apis/aviary.iraven.io/v1alpha1/namespaces/" + space + "/runs/"

// base gives the object of a run, or nil.
func (c *cluster) base(run string) fields { return c.kube.Read(baseRuns + ctl.NameOf(run)) }

// says is what the operator of the base writes.
func (c *cluster) says(run string, state fields) {
	c.t.Helper()
	o := c.base(run)
	require.NotNil(c.t, o)
	state["id"] = "run_A"
	if state["state"] == "running" {
		state["startedAt"] = c.clock.Now().UTC().Format(time.RFC3339)
	}
	o["status"] = state
	c.kube.Set(baseRuns+ctl.NameOf(run), o)
}

func (c *cluster) confirm() {
	c.t.Helper()
	c.change(c.entry.ID, members.Change{Members: []members.Entry{c.entry}})
}

func (c *cluster) assignment(run string) fields {
	return c.kube.Read("/apis/gleipnir.iraven.io/v1alpha1/namespaces/" + space + "/assignments/" + ctl.NameOf(run))
}

func (c *cluster) placementOf(run string) (state string) {
	c.t.Helper()
	require.NoError(c.t, c.store.DB.QueryOne(c.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT state FROM gleipnir_placements WHERE run_id = ?", Args: []any{run}}, &state))
	return state
}

func TestController_FromTheQueueToTheEnd(t *testing.T) {
	c := openCluster(t)
	c.server.Twice(true)
	me := c.person()
	c.turn()
	c.confirm()
	made := c.ask(me, 3, long)
	c.until("the first two are made", func() bool { return c.base(made[0]) != nil && c.base(made[1]) != nil })
	require.Nil(t, c.base(made[2]), "there is room for two")
	c.says(made[0], fields{"state": "running"})
	c.until("it runs", c.in(made[0], "running"))
	c.says(made[0], fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("it ends", c.in(made[0], "completed"))
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "ending", "completed"}, c.states(made[0]))
	c.until("the next gets its room", func() bool { return c.base(made[2]) != nil })
	require.Equal(t, "ended", c.placementOf(made[0]))

	// The owner stops one. The cause is that of the installation.
	c.says(made[1], fields{"state": "running"})
	c.until("it runs", c.in(made[1], "running"))
	_, _ = c.call(me, "POST", runs+"/"+made[1]+"/stop", "", "")
	c.until("it is stopped", c.in(made[1], "interrupted"))
	require.Nil(t, c.base(made[1]))

	c.says(made[2], fields{"state": "failed", "end": fields{"reason": "not_started"}, "failure": fields{"code": "start_failed", "message": "No\nnode."}})
	c.until("it failed", c.in(made[2], "failed"))
	_, cause := c.state(made[2])
	require.Equal(t, "The cluster ended the run: start_failed: No node.", cause)

	require.NotNil(t, c.assignment(made[0]))
	c.clock.Add(time.Hour)
	c.until("nothing is left", func() bool { return c.assignment(made[0]) == nil && c.assignment(made[1]) == nil })
	for range 3 {
		c.turn()
	}
	require.Nil(t, c.assignment(made[0]), "what is over is not made again")
}

// dying is the way of a process to the installation and to its cluster. It is cut behind a number of calls. The last one arrives, and its
// answer does not.
type dying struct {
	next http.RoundTripper
	left int
}

func (d *dying) RoundTrip(r *http.Request) (*http.Response, error) {
	if d.left--; d.left < 0 {
		return nil, errors.New("cut")
	}
	res, err := d.next.RoundTrip(r)
	if err == nil && d.left == 0 {
		_ = res.Body.Close()
		return nil, errors.New("cut")
	}
	return res, err
}

// The controller dies behind its first call, in another test behind its second, and so on: once a call to the installation, once one to the
// cluster. Each run is placed and made once.
func TestController_DiesBehindEachCall(t *testing.T) {
	for calls := 1; calls <= 12; calls++ {
		for _, where := range []string{"installation", "cluster"} {
			t.Run(where+" "+strconv.Itoa(calls), func(t *testing.T) {
				t.Parallel()
				c := openCluster(t)
				me := c.person()
				c.confirm()
				made := c.ask(me, 2, long)
				way := &dying{http.DefaultTransport, calls}
				if where == "cluster" {
					way.next = c.now.Work.Kube.HTTP.Transport
					c.now.Work.Kube.HTTP = &http.Client{Transport: way}
				} else {
					c.now.API.HTTP = &http.Client{Transport: way}
				}
				c.until("it dies", func() bool { return way.left <= 0 })
				before := map[string]any{}
				for _, id := range made {
					if o := c.base(id); o != nil {
						before[id] = o["metadata"].(fields)["uid"]
					}
				}
				c.now.Close()
				c.start()
				// A term may rise by one in five seconds.
				c.clock.Add(10 * time.Second)
				c.until("both are made", func() bool { return c.base(made[0]) != nil && c.base(made[1]) != nil })
				for _, id := range made {
					if was := before[id]; was != nil {
						require.Equal(t, was, c.base(id)["metadata"].(fields)["uid"])
					}
					c.says(id, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
					c.until("it ends", c.in(id, "completed"))
				}
				var n int
				require.NoError(t, c.store.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_placements"}, &n))
				require.Equal(t, len(made), n)
			})
		}
	}
}

// Somebody removed the assignment of a run that runs. Nobody would end it in time any more, so it is ended now.
func TestController_AnAssignmentThatIsGone(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	id := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(id) != nil })
	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
	require.NoError(t, c.now.Work.Kube.DeleteKind(t.Context(), ctl.Assignments, space, ctl.NameOf(id), c.assignment(id)["metadata"].(fields)["uid"].(string)))
	c.until("it ends", c.in(id, "interrupted"))
	require.Nil(t, c.base(id))
}

// A run with a folder gets an end that says why, and so does one that is stopped before it is placed.
func TestController_WhatItCannotRun(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	id := c.ask(me, 1, `{"kind":"command","image":"standard","command":["true"],"outputs":["report.json"]}`)[0]
	c.until("it ends", c.in(id, "interrupted"))
	_, cause := c.state(id)
	require.Contains(t, cause, "named outputs")
	require.Nil(t, c.base(id))
	next := c.ask(me, 1, long)[0]
	c.until("the controller goes on", func() bool { return c.base(next) != nil })
}

// The database is put back from a backup of the moment before the second run. The controller tells what its log holds, ends the run that the
// database does not know, and goes on.
func TestController_TheDatabaseIsPutBack(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	known := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(known) != nil })
	c.says(known, fields{"state": "running"})
	c.until("it runs", c.in(known, "running"))
	again := c.backup()
	unknown := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(unknown) != nil })
	c.says(unknown, fields{"state": "running"})
	c.until("it runs", c.in(unknown, "running"))
	again()
	c.until("the unknown one is gone", func() bool { return c.base(unknown) == nil })
	require.True(t, c.in(known, "running")())
	c.says(known, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("the known one ends", c.in(known, "completed"))
	next := c.ask(me, 1, long)[0]
	c.until("the next is made", func() bool { return c.base(next) != nil })
}

// A new round begins a new log. What runs goes on, and its end is taken under the old number.
func TestController_ANewRound(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	old := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(old) != nil })
	c.says(old, fields{"state": "running"})
	c.until("it runs", c.in(old, "running"))
	c.change(c.entry.ID, members.Change{NewRound: true})
	next := c.ask(me, 1, long)[0]
	c.until("the next is made", func() bool { return c.base(next) != nil })
	require.True(t, strings.HasPrefix(c.assignment(next)["spec"].(fields)["number"].(string), "2."))
	c.says(old, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("the old one ends", c.in(old, "completed"))
}

// The log lost what it placed. Nothing is placed before a new round.
func TestController_ALogThatWentBack(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	old := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(old) != nil })
	c.says(old, fields{"state": "running"})
	c.until("it runs", c.in(old, "running"))
	c.now.Close()
	c.stores = placement.Memory(1)
	c.start()
	next := c.ask(me, 1, long)[0]
	c.clock.Add(time.Minute)
	for range 40 {
		c.turn()
		time.Sleep(50 * time.Millisecond)
	}
	require.Nil(t, c.base(next))
	require.True(t, c.in(old, "running")(), "what runs goes on")
	c.change(c.entry.ID, members.Change{NewRound: true})
	c.until("the next is made", func() bool { return c.base(next) != nil })
}
