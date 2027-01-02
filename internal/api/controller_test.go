package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ctl "github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/odin/pkg/rq"
)

// cluster is the controller of this repository at the API of this package, with a stand-in for the API server of its cluster.
type cluster struct {
	*clusters
	entry members.Entry
	key   string
	// trusted is the Secret after the last round that was right.
	trusted fields
	kube    *kubetest.Server
	spaces  map[string]string
	stores  placement.Stores
	now     *ctl.Controller
	// core is the base behind its session. Without it no run has a folder or a result.
	core *core
}

type fields = map[string]any

// long is a run with the longest limit: the clock of these tests runs ahead while a leader is elected.
const long = `{"kind":"command","image":"standard","command":["true"],"limits":{"time_seconds":86400}}`

func openCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{clusters: openClusters(t), stores: placement.Memory(0)}
	c.kube = kubetest.New(t, c.clock)
	c.kube.Set("/apis/aviary.iraven.io/v1alpha1/clusterpolicies/aviary",
		fields{"spec": fields{"levels": []any{fields{"name": "container"}}, "images": []any{fields{"name": "standard", "for": []any{"command"}}, fields{"name": "python", "for": []any{"command"}}}},
			"status": fields{"levels": []any{"container"}, "maxRuns": 2}})
	c.kube.Set(secretPath, fields{"metadata": fields{"name": ctl.SecretName}})
	c.kube.Set(memberPath, fields{"metadata": fields{"name": ctl.MemberName}, "spec": fields{"address": "a.example.com:8443"}})
	c.start()
	return c
}

const (
	secretPath = "/api/v1/namespaces/test/secrets/" + ctl.SecretName
	memberPath = "/apis/gleipnir.iraven.io/v1alpha1/namespaces/test/members/" + ctl.MemberName
)

// shows is a field of what the member shows.
func (c *cluster) shows(field string) any {
	state, _ := c.kube.Read(memberPath)["status"].(fields)
	return state[field]
}

// start is a new process of the controller. The log and the objects are those of before.
func (c *cluster) start() {
	c.t.Helper()
	api := &ctl.Installation{Address: c.url, HTTP: http.DefaultClient}
	k := c.kube.Pod().Client
	pin := []string{strings.Repeat("d", 44), strings.Repeat("c", 44)}
	// The word is good for one join. A later start must not need it.
	me, err := ctl.Identify(c.t.Context(), k, "test", api, ctl.Joining{Version: "0.1.0", CoreKeys: pin, Word: func() (string, error) { return c.word(), nil }})
	require.NoError(c.t, err)
	if c.entry.ID == "" {
		seed, err := base64.StdEncoding.DecodeString(c.kube.Read(secretPath)["data"].(fields)["private_key"].(string))
		require.NoError(c.t, err)
		public := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
		c.entry = members.Entry{ID: me.ID, State: members.Active, PublicKey: base64.StdEncoding.EncodeToString(public), CorePin: members.Pin(pin),
			Address: "a.example.com:8443", Vote: true}
	}
	require.Equal(c.t, c.entry.ID, me.ID)
	api.Key, c.key = me.Key, me.Key
	all := &owners.Owners{Kube: c.kube.Pod().Client, Self: "controller", Clock: c.clock}
	c.now = &ctl.Controller{Member: me.ID, Trust: me.Trust, Room: 5, Home: "test", Remember: me.Remember, Standing: me.Standing, API: api,
		Work:   &ctl.Work{Kube: all.Kube, Owners: all, Clock: c.clock},
		Stores: func(context.Context, uint64) (placement.Stores, error) { return c.stores, nil }}
	if c.core != nil {
		f := &ctl.Files{Owners: all, API: api, Base: func(space string) (ctl.Base, string, error) { return c.core.line(), "key of " + space, nil }, Dir: c.t.TempDir(), Pause: time.Millisecond}
		ctx, stop := context.WithCancel(c.t.Context())
		if c.core.stop != nil {
			c.core.stop() // the process before
		}
		c.core.stop = stop
		require.NoError(c.t, f.Start(ctx))
		c.now.Work.Files = f
	}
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

// space is the namespace of the owner of a run, or empty while the owner has none. It stays when the database is put back to a time before the run.
func (c *cluster) space(run string) string {
	c.t.Helper()
	if c.spaces[run] == "" {
		var space string
		err := c.store.DB.QueryOne(c.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT o.space FROM gleipnir_owners o JOIN gleipnir_runs r ON r.owner = o.owner WHERE r.id = ?", Args: []any{run}}, &space)
		if err != nil {
			return ""
		}
		if c.spaces == nil {
			c.spaces = map[string]string{}
		}
		c.spaces[run] = space
	}
	return c.spaces[run]
}

func (c *cluster) basePath(run string) string {
	return "/apis/aviary.iraven.io/v1alpha1/namespaces/" + c.space(run) + "/runs/" + ctl.NameOf(run)
}

// base gives the object of a run, or nil.
func (c *cluster) base(run string) fields { return c.kube.Read(c.basePath(run)) }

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
	c.kube.Set(c.basePath(run), o)
}

func (c *cluster) confirm() {
	c.t.Helper()
	c.change(c.entry.ID, members.Change{Members: []members.Entry{c.entry}})
}

func (c *cluster) assignment(run string) fields {
	return c.kube.Read("/apis/gleipnir.iraven.io/v1alpha1/namespaces/" + c.space(run) + "/assignments/" + ctl.NameOf(run))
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
	ended := c.clock.Now()
	c.until("the next gets its room", func() bool { return c.base(made[2]) != nil })
	require.Greater(t, c.clock.Now().Sub(ended), 7*time.Second, "the base still counts the one that ended")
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
	require.NoError(t, c.now.Work.Kube.DeleteKind(t.Context(), ctl.Assignments, c.space(id), ctl.NameOf(id), c.assignment(id)["metadata"].(fields)["uid"].(string)))
	c.until("it ends", c.in(id, "interrupted"))
	require.Nil(t, c.base(id))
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

// A round that is only named, and changes that do not count, leave the log as it is. The member shows an alarm.
func TestController_ARoundThatIsNotSigned(t *testing.T) {
	c := openCluster(t)
	require.Equal(t, c.handlers.Members.Trust.Fingerprint(c.entry.PublicKey, c.entry.CorePin), c.shows("fingerprint"))
	c.confirm()
	c.until("it leads", func() bool { return c.shows("leads") == true })
	require.Equal(t, []any{"gleipnir.iraven.io/level=normal"}, c.shows("tags"))
	_, listed := c.call(c.me, "GET", membersPath, "", "")
	require.Equal(t, []any{"standard", "python"}, listed["members"].([]any)[0].(map[string]any)["images"])
	require.Equal(t, "", c.shows("alarm"))
	require.NotNil(t, c.shows("lastContact"))

	_, stranger, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	other, _ := c.join()
	c.trusted = c.kube.Read(secretPath)
	sign := func(change members.Change, version, round int64, key ed25519.PrivateKey) members.Signed {
		change.Installation, change.Version, change.Round = "tnt_a", version, round
		s, err := members.Sign(change, key)
		require.NoError(t, err)
		return s
	}
	gone := c.entry
	gone.State, gone.Vote = members.Gone, false
	for name, lie := range map[string]struct {
		round   int64
		changes []members.Signed
		alarm   string
	}{
		"no change":       {9, nil, ctl.AlarmNotSigned},
		"an unknown key":  {2, []members.Signed{sign(members.Change{NewRound: true}, 2, 2, stranger)}, ctl.AlarmRefused},
		"the same round":  {1, []members.Signed{sign(members.Change{NewRound: true}, 2, 1, c.clusters.key)}, ctl.AlarmRefused},
		"another member":  {2, []members.Signed{sign(members.Change{Members: []members.Entry{gone, other}}, 2, 2, c.clusters.key)}, ctl.AlarmNotVoter},
		"fewer than once": {1, nil, ctl.AlarmWentBack},
	} {
		t.Run(name, func(t *testing.T) {
			c.now.Close()
			c.start()
			c.until("it leads", func() bool { return c.shows("leads") == true })
			c.now.API.HTTP = &http.Client{Transport: lying{lie.round, lie.changes, name == "fewer than once"}}
			c.clock.Add(30 * time.Second)
			c.until("the alarm", func() bool { return c.shows("alarm") == lie.alarm })
			require.EqualValues(t, 1, c.shows("round"))
			require.Equal(t, true, c.shows("leads"))
			// The next answer that is right ends the alarm. A checkpoint that the lie left would hold it up.
			c.now.Close()
			if name == "another member" {
				c.kube.Set(secretPath, c.trusted)
			}
			c.start()
			require.NotNil(t, c.now.Trust.Checkpoint, "a later start takes no older list")
			c.until("no alarm", func() bool { return c.shows("alarm") == "" && c.shows("leads") == true })
			c.trusted = c.kube.Read(secretPath)
		})
	}
	id := c.ask(c.person(), 1, long)[0]
	c.until("it is made", func() bool { return c.base(id) != nil })
}

// lying answers the call for the changes with something else.
type lying struct {
	round   int64
	changes []members.Signed
	fewer   bool
}

func (l lying) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(r.URL.Path, "/call") {
		return http.DefaultTransport.RoundTrip(r)
	}
	version := 1 + len(l.changes)
	if l.fewer {
		version = 0
	}
	b, err := json.Marshal(fields{"version": version, "round": l.round, "state": "active", "changes": append([]members.Signed{}, l.changes...)})
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(b)), Header: http.Header{}, Request: r}, err
}

// A cluster that is to be emptied gets nothing new. What runs goes on.
func TestController_Drain(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	first := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(first) != nil })
	m := c.kube.Read(memberPath)
	m["spec"].(fields)["drain"] = true
	c.kube.Set(memberPath, m)
	c.turn()
	second := c.ask(me, 1, long)[0]
	for range 20 {
		c.turn()
	}
	require.Nil(t, c.base(second))
	c.says(first, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("the first ends", c.in(first, "completed"))
	m = c.kube.Read(memberPath)
	m["spec"].(fields)["drain"] = false
	c.kube.Set(memberPath, m)
	c.until("the second is made", func() bool { return c.base(second) != nil })
}

// A cluster whose check refuses it gets no work, a caller is told so, and it goes on once the check is good.
func TestController_APlaceThatIsNotReady(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	lacks := place.Check{Store: place.StoreEtcd, Lines: []place.Line{{Name: "network rules", State: place.Missing, Refuses: true, Say: "no"}}}
	hold, found := make(chan struct{}), make(chan place.Check, 1)
	c.now.Check = func(context.Context) place.Check { <-hold; return <-found }
	early := c.ask(me, 1, long)[0]
	c.until("it leads", func() bool { return c.shows("leads") == true })
	for range 30 {
		c.turn()
	}
	require.Nil(t, c.base(early), "nothing is taken before the first check")

	close(hold)
	found <- lacks
	c.until("it is shown", func() bool { return fmt.Sprint(c.shows("missing")) == "[network rules]" })
	c.clock.Add(time.Minute)
	said := func() string {
		is, err := c.store.Checked(t.Context(), c.entry.ID)
		require.NoError(t, err)
		return is
	}
	c.until("the installation knows", func() bool { return strings.Contains(said(), "network rules") })
	status, out := c.call(me, "POST", "/gleipnir/v1/runs", "a-key-of-its-own", long)
	require.Equal(t, []any{409, "place_not_ready"}, []any{status, out["error"].(map[string]any)["code"]})
	require.Nil(t, c.base(early))

	found <- place.Check{Store: place.StoreKineSQLite}
	c.clock.Add(5 * time.Minute)
	before := c.clock.Now()
	c.until("the run is made", func() bool { return c.base(early) != nil })
	require.Less(t, c.clock.Now().Sub(before), 30*time.Minute, "a place that was refused is looked at again soon")
	require.Empty(t, c.shows("missing"))
	require.Contains(t, c.shows("tags"), "gleipnir.iraven.io/store=kine-sqlite")
	c.clock.Add(time.Minute)
	c.until("the installation knows that it is good", func() bool { return strings.Contains(said(), place.StoreKineSQLite) })
	// The login of before has ended meanwhile.
	status, _ = c.call(c.person(), "POST", "/gleipnir/v1/runs", "a-key-of-its-own", long)
	require.Equal(t, 201, status)
}
