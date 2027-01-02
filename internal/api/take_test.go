package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// controller is a stand-in for the controller of a cluster.
type controller struct {
	c           *clusters
	id, key     string
	round, term int64
	seen        string
}

func (c *clusters) controller(vote bool, replaces ...members.Entry) (*controller, members.Entry) {
	c.t.Helper()
	e, key := c.join()
	e.Vote = vote
	change := members.Change{Members: []members.Entry{e}}
	for _, old := range replaces {
		old.State, old.Vote = members.Gone, false
		change.Members = append(change.Members, old)
	}
	c.change(e.ID, change)
	return &controller{c: c, id: e.ID, key: key, round: c.list.Round, term: 1}, e
}

func (m *controller) raw(method, path, body string) (int, []byte) {
	m.c.t.Helper()
	path = "/gleipnir/member/v1/" + path
	r, err := http.NewRequestWithContext(m.c.t.Context(), method, m.c.url+path, strings.NewReader(body))
	require.NoError(m.c.t, err)
	r.Header.Set("Gleipnir-Member-Key", m.key)
	res, err := http.DefaultClient.Do(r)
	require.NoError(m.c.t, err)
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	require.NoError(m.c.t, err)
	if res.Header.Get("Content-Type") != "application/octet-stream" {
		apitest.Answer(m.c.t, method, path, res.StatusCode, b)
	}
	return res.StatusCode, b
}

// ask gives the code of an error, or empty.
func (m *controller) ask(method, path string, body map[string]any, out any) string {
	m.c.t.Helper()
	text := ""
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(m.c.t, err)
		text = string(b)
	}
	status, b := m.raw(method, path, text)
	var e struct {
		Error struct{ Code string }
	}
	require.NoError(m.c.t, json.Unmarshal(b, &e), string(b))
	require.Equal(m.c.t, status == 200, e.Error.Code == "", string(b))
	if status == 200 && out != nil {
		require.NoError(m.c.t, json.Unmarshal(b, out))
	}
	return e.Error.Code
}

func (m *controller) lead(more map[string]any) map[string]any {
	out := map[string]any{"protocol": 1, "round": m.round, "term": m.term, "seen": m.seen}
	for k, v := range more {
		out[k] = v
	}
	return out
}

type answer struct {
	Seen       string
	Runs       []takenRun
	Placements []openPlacement
}

func (a answer) ids() []string {
	out := []string{}
	for _, r := range a.Runs {
		out = append(out, r.ID)
	}
	return out
}

func (m *controller) take(want int) (answer, string) {
	m.c.t.Helper()
	var a answer
	code := m.ask("POST", "take", m.lead(map[string]any{"want": want}), &a)
	if code == "" {
		m.seen = a.Seen
	}
	return a, code
}

func (m *controller) open() (answer, string) {
	m.c.t.Helper()
	var a answer
	code := m.ask("POST", "take", m.lead(map[string]any{"open": true}), &a)
	return a, code
}

func (m *controller) say(state, run string, round, position int64) string {
	m.c.t.Helper()
	return m.ask("POST", "placed", m.lead(map[string]any{"run": run, "member": m.id, "number": fmt.Sprintf("%d.%d", round, position), "state": state}), nil)
}

func (m *controller) place(run string, position int64) string {
	m.c.t.Helper()
	return m.say("placed", run, m.round, position)
}

func (m *controller) needs(run string, position int64) string {
	m.c.t.Helper()
	return m.ask("GET", fmt.Sprintf("runs/%s/%d.%d/needs", run, m.round, position), nil, nil)
}

func (m *controller) started(run string, position int64) string {
	m.c.t.Helper()
	return m.ask("POST", fmt.Sprintf("runs/%s/%d.%d/started", run, m.round, position), nil, nil)
}

// anotherLife is a count that no database here gave.
const anotherLife = "lif_00000000000000000000000000.7"

// waits gives the name of the restore that is open.
func (m *controller) waits() string {
	m.c.t.Helper()
	b, err := json.Marshal(m.lead(map[string]any{"want": 1}))
	require.NoError(m.c.t, err)
	_, raw := m.raw("POST", "take", string(b))
	var e struct {
		Error struct {
			Code    string
			Details struct{ Restore string }
		}
	}
	require.NoError(m.c.t, json.Unmarshal(raw, &e))
	require.Equal(m.c.t, "restored", e.Error.Code)
	return e.Error.Details.Restore
}

// restore says what the leader holds, and goes on from the count that it gets for it.
func (m *controller) restore(held map[string]any) (unknown []string, code string) {
	m.c.t.Helper()
	held["restore"] = m.waits()
	var out struct {
		Unknown []string
		Seen    string
	}
	if code = m.ask("POST", "restored", m.lead(held), &out); code == "" {
		m.seen = out.Seen
	}
	return out.Unknown, code
}

func (c *clusters) person() string {
	return c.issuer.Token(c.t, map[string]any{"role": "admin", "sub": ids.New("usr")})
}

// ask makes n runs, each a moment after the one before, and gives their ids.
func (c *clusters) ask(who string, n int, body string) []string {
	c.t.Helper()
	var out []string
	for range n {
		c.clock.Add(time.Millisecond)
		status, r := c.call(who, "POST", runs, ids.New("key"), body)
		require.Equal(c.t, 201, status, r)
		out = append(out, r["id"].(string))
	}
	return out
}

func (c *clusters) state(id string) (state, cause string) {
	c.t.Helper()
	var why *string
	require.NoError(c.t, c.store.DB.QueryOne(c.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT state, cause FROM gleipnir_runs WHERE id = ?", Args: []any{id}}, &state, &why))
	if why != nil {
		cause = *why
	}
	return state, cause
}

// states gives the state of each event that the run has for a change of state.
func (c *clusters) states(id string) (out []string) {
	c.t.Helper()
	rows, err := c.store.DB.Query(c.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT value ->> 'state' FROM gleipnir_runs, json_each(marks) WHERE gleipnir_runs.id = ? ORDER BY key", Args: []any{id}})
	require.NoError(c.t, err)
	for rows.Next() {
		var s string
		require.NoError(c.t, rows.Scan(&s))
		out = append(out, s)
	}
	return out
}

func (c *clusters) write(text string, args ...any) {
	c.t.Helper()
	_, err := c.store.DB.Exec(c.t.Context(), rq.Stmt{SQL: text, Args: args})
	require.NoError(c.t, err)
}

func (c *clusters) alarm(id string) any {
	c.t.Helper()
	_, out := c.call(c.me, "GET", membersPath, "", "")
	for _, m := range out["members"].([]any) {
		if m := m.(map[string]any); m["id"] == id {
			return m["alarm"]
		}
	}
	return "no such member"
}

func TestTake_FromTheQueueToTheMember(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	me := c.person()
	c.refused("no_place", 503, me, "POST", runs, "a", hi)
	m, _ := c.controller(true)
	made := c.ask(me, 3, hi)
	a, code := m.take(2)
	require.Empty(t, code)
	require.Equal(t, made[:2], a.ids())
	require.Regexp(t, `^lif_[0-9a-z]{26}\.1$`, a.Seen)
	require.Empty(t, a.Runs[0].Members)

	require.Equal(t, "not_placed", m.needs(made[0], 1))
	require.Empty(t, m.place(made[0], 1))
	require.Empty(t, m.place(made[0], 1), "the same words again")
	state, _ := c.state(made[0])
	require.Equal(t, "preparing", state)
	require.Equal(t, "not_placed", m.started(made[0], 1), "nobody fetched it yet")
	require.Equal(t, "not_placed", m.needs(made[0], 2))
	require.Equal(t, "not_placed", m.needs(made[1], 1))
	var needs struct {
		ID, Owner, Image string
		Command          []string
	}
	require.Empty(t, m.ask("GET", "runs/"+made[0]+"/1.1/needs", nil, &needs))
	require.Equal(t, made[0], needs.ID)
	require.Regexp(t, "^gl-[a-z2-7]{20}$", needs.Owner)
	require.Equal(t, a.Runs[0].Owner, needs.Owner)
	require.NotEmpty(t, needs.Command)
	require.Empty(t, m.needs(made[0], 1), "an answer may be lost")
	require.Empty(t, m.started(made[0], 1))
	require.Empty(t, m.started(made[0], 1))
	require.Equal(t, "run_started", m.needs(made[0], 1))
	require.Equal(t, "not_taken", m.place(made[2], 2), "it was not taken in")

	// A leader that dies before its first entry: the next one gets what was taken, and what is open.
	m.term = 2
	a, code = m.open()
	require.Empty(t, code)
	require.Equal(t, []string{made[1]}, a.ids())
	require.Equal(t, []openPlacement{{made[0], m.id, "1.1"}}, a.Placements)
	a, _ = m.take(10)
	require.Equal(t, made[2:], a.ids())

	// The owner stops one before it is placed, and one after.
	_, _ = c.call(me, "POST", runs+"/"+made[1]+"/stop", "", "")
	require.Empty(t, m.place(made[1], 2))
	require.Equal(t, "run_over", m.needs(made[1], 2))
	require.Empty(t, m.place(made[2], 3))
	_, _ = c.call(me, "POST", runs+"/"+made[2]+"/stop", "", "")
	require.Equal(t, "run_over", m.needs(made[2], 3))
}

func TestTake_TheLeaderIsFenced(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	m, _ := c.controller(true)
	made := c.ask(c.person(), 30, hi)
	m.term = 5
	_, code := m.take(1)
	require.Empty(t, code)
	old := *m
	old.term = 4
	_, code = old.take(1)
	require.Equal(t, "not_leader", code)
	require.Equal(t, "not_leader", old.place(made[0], 1))
	old.term, old.round = 5, 2
	_, code = old.take(1)
	require.Equal(t, "not_leader", code, "only a signed change raises the round")

	far := *m
	far.term = 16
	_, code = far.take(1)
	require.Equal(t, "term_too_far", code)
	require.Equal(t, "term_too_far", far.place(made[0], 1))
	require.Equal(t, "term_too_far", c.alarm(m.id))
	a, code := m.take(1)
	require.Empty(t, code, "the highest term seen did not move")
	require.Equal(t, made[1:2], a.ids())
	c.clock.Add(5 * time.Second)
	_, code = far.take(1)
	require.Empty(t, code, "one more after five seconds")
	_, code = m.take(1)
	require.Equal(t, "not_leader", code)

	// What a call names moves nothing.
	require.Empty(t, far.ask("POST", "call", map[string]any{"protocol": 1, "members": 1, "round": 9, "term": 900, "log_head": 7, "free": 3,
		"tags": []string{"arch=arm64"}, "check": map[string]any{"ok": true}}, nil))
	_, code = far.take(1)
	require.Empty(t, code)
	for field, bad := range map[string]any{"tags": []string{"a"}, "check": "a", "free": -1, "term": -1, "round": -1, "log_head": -1} {
		require.Equal(t, "invalid_request", far.ask("POST", "call", map[string]any{"protocol": 1, "members": 1, field: bad}, nil), field)
	}
	require.Equal(t, "protocol_too_old", far.ask("POST", "take", map[string]any{"protocol": 0, "round": 1, "term": 16, "want": 1}, nil))
	for _, bad := range []map[string]any{{"want": 0}, {"want": 1001}, {"want": 1, "open": true}, {"want": 1, "term": 0}, {"want": 1, "seen": "1"}} {
		require.Equal(t, "invalid_request", far.ask("POST", "take", far.lead(bad), nil), bad)
	}
}

func TestTake_OnlyAMemberWithAVoteLeads(t *testing.T) {
	c := openClusters(t)
	m, _ := c.controller(false)
	made := c.ask(c.person(), 1, hi)
	m.round, m.term = 1, 900
	_, code := m.take(1)
	require.Equal(t, "no_vote", code)
	require.Equal(t, "no_vote", m.place(made[0], 1))
	require.Equal(t, "no_vote", m.ask("POST", "went_back", m.lead(nil), nil))
	require.Equal(t, "no_vote", m.ask("POST", "restored", m.lead(nil), nil))
	state, _ := c.state(made[0])
	require.Equal(t, "queued", state)

	// A row that says active, and even that it has the vote, is no signature.
	e, key := c.join()
	c.write("UPDATE gleipnir_members SET state = 'active', vote = 1 WHERE id = ?", e.ID)
	forged := &controller{c: c, id: e.ID, key: key, round: c.list.Round, term: 1}
	_, code = forged.take(1)
	require.Equal(t, "member_not_confirmed", code)
	require.Equal(t, "member_not_confirmed", forged.needs(made[0], 1))
}

func TestPlaced_LateWordsAreTaken(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	m, _ := c.controller(true)
	made := c.ask(c.person(), 102, hi)
	_, code := m.take(200)
	require.Empty(t, code)
	for i, id := range made[:101] {
		require.Empty(t, m.place(id, int64(i+1)))
	}
	require.Empty(t, m.place(made[0], 1))
	a, _ := m.open()
	require.Len(t, a.Placements, 101, "also the one far below the newest")
	require.Empty(t, m.say("ended", made[0], 1, 1))
	require.Empty(t, m.say("ended", made[0], 1, 1))
	require.Empty(t, m.say("lost", made[0], 1, 1), "the first word stays")
	require.Equal(t, "not_placed", m.say("ended", made[0], 1, 2))
	require.Equal(t, "not_placed", m.needs(made[0], 1))
	a, _ = m.open()
	require.Len(t, a.Placements, 100)
	require.Empty(t, m.place(made[101], 102))
	_, out := c.call(c.me, "GET", membersPath+"/"+m.id+"/runs?limit=100", "", "")
	require.Len(t, out["runs"], 100)
	_, out = c.call(c.me, "GET", membersPath+"/"+m.id+"/runs?limit=100&cursor="+out["next_cursor"].(string), "", "")
	require.Len(t, out["runs"], 2)
	require.Equal(t, "ended", out["runs"].([]any)[1].(map[string]any)["state"])
}

func TestPlaced_ALogThatWentBack(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	m, _ := c.controller(true)
	made := c.ask(c.person(), 4, hi)
	_, _ = m.take(3)
	require.Empty(t, m.place(made[0], 1))
	require.Equal(t, "log_went_back", m.place(made[1], 1), "the number belongs to another run")
	require.Equal(t, "log_went_back", c.alarm(m.id))
	_, code := m.take(1)
	require.Equal(t, "log_went_back", code)
	_, code = m.open()
	require.Equal(t, "log_went_back", code)
	require.Equal(t, "log_went_back", m.place(made[1], 2))
	require.Empty(t, m.place(made[0], 1), "what is held already is no news")
	require.Empty(t, m.say("ended", made[0], 1, 1))

	c.change(m.id, members.Change{NewRound: true})
	require.Equal(t, "not_leader", m.place(made[1], 1))
	m.round, m.term = 2, 1
	require.Empty(t, m.place(made[1], 1))
	require.Equal(t, "not_placed", (&controller{c: c, key: m.key, round: 1}).needs(made[0], 1))
	require.Equal(t, "already_placed", m.place(made[0], 2))
	require.Equal(t, "log_went_back", m.place(made[1], 3), "another number for a run of this round")

	c.change(m.id, members.Change{NewRound: true})
	m.round = 3
	require.Empty(t, m.ask("POST", "went_back", m.lead(nil), nil))
	_, code = m.take(1)
	require.Equal(t, "log_went_back", code)
}

func TestTake_AClusterInstalledAnewTakesOver(t *testing.T) {
	c := openClusters(t)
	one, e := c.controller(true)
	who := c.person()
	made := c.ask(who, 4, hi)
	for one.term = 1; one.term < 8; one.term++ {
		_, code := one.take(1)
		require.Empty(t, code)
	}
	bound := c.ask(who, 1, strings.Replace(hi, "{", `{"place":"`+one.id+`",`, 1))
	free := c.ask(who, 1, hi)
	two, _ := c.controller(true, e)
	a, code := two.open()
	require.Empty(t, code)
	require.Equal(t, made, a.ids())
	a, code = two.take(10)
	require.Empty(t, code)
	require.Equal(t, free, a.ids(), "a run that is bound to the old one goes nowhere")
	require.Empty(t, two.place(free[0], 1))
	_, code = one.take(1)
	require.Equal(t, "member_not_confirmed", code)
	require.Equal(t, "member_not_confirmed", one.needs(made[0], 1))
	require.NotEmpty(t, bound)
}

func TestTake_OwnersTakeTurnsAndFoldersMustHaveCome(t *testing.T) {
	c := openClusters(t)
	m, _ := c.controller(true)
	many, one := c.ask(c.person(), 100, hi), c.ask(c.person(), 1, hi)
	a, _ := m.take(3)
	require.Equal(t, []string{many[0], one[0], many[1]}, a.ids())
	require.Equal(t, a.Runs[0].Owner, a.Runs[2].Owner)
	require.NotEqual(t, a.Runs[0].Owner, a.Runs[1].Owner)
	again, _ := m.open()
	require.ElementsMatch(t, a.Runs, again.Runs, "a new leader hears the same names")
	late := c.ask(c.person(), 2, hi)
	a, _ = m.take(3)
	require.Equal(t, []string{late[0], late[1], many[2]}, a.ids(), "whoever has the fewest comes first")

	who := c.person()
	folder := c.ask(who, 1, strings.Replace(hi, "{", `{"inputs":{"workspace":{"bytes":3,"sha256":"`+strings.Repeat("a", 64)+`"}},`, 1))[0]
	a, _ = m.take(1)
	require.NotContains(t, a.ids(), folder)
	require.NoError(t, c.files.Put(t.Context(), "piece", strings.NewReader("abc"), 3))
	stored, err := c.store.AddPart(t.Context(), folder, domain.Workspace, domain.InputPart{Bytes: 3, SHA256: "x", Object: "piece"})
	require.NoError(t, err)
	require.True(t, stored)
	a, _ = m.take(1)
	require.Equal(t, []string{folder}, a.ids())
	require.Empty(t, m.place(folder, 1))
	at := "runs/" + folder + "/1.1/workspace/"
	require.Equal(t, "not_placed", m.ask("GET", at+"0", nil, nil))
	require.Empty(t, m.needs(folder, 1))
	require.Empty(t, m.started(folder, 1))
	status, b := m.raw("GET", at+"0", "")
	require.Equal(t, 200, status)
	require.Equal(t, "abc", string(b))
	require.Equal(t, "not_found", m.ask("GET", at+"1", nil, nil))
}

func TestMemberRuns_ASilentMember(t *testing.T) {
	c := openClusters(t)
	m, _ := c.controller(true)
	made := c.ask(c.person(), 1, hi)
	_, _ = m.take(1)
	require.Empty(t, m.place(made[0], 1))
	require.Empty(t, m.needs(made[0], 1))
	require.Empty(t, m.ask("POST", "call", map[string]any{"protocol": 1, "members": 1}, nil))
	shown := func() map[string]any {
		t.Helper()
		_, out := c.call(c.admin(), "GET", membersPath+"/"+m.id+"/runs", "", "")
		return out["runs"].([]any)[0].(map[string]any)
	}
	require.Equal(t, "placed", shown()["state"])
	require.NotNil(t, shown()["needs_at"])
	c.clock.Add(2 * time.Minute)
	require.Equal(t, "cut_off", shown()["state"])
	require.NotNil(t, shown()["surely_ended_at"])
	c.clock.Add(3 * time.Hour)
	require.Equal(t, "lost", shown()["state"])
	require.Equal(t, "Not confirmed by the clusters.", shown()["note"])
	c.refused("forbidden", 403, c.issuer.Token(t, nil), "GET", membersPath+"/"+m.id+"/runs", "", "")
	c.refused("not_found", 404, c.admin(), "GET", membersPath+"/"+ids.New("mem")+"/runs", "", "")
}

// A copy of `gleipnir follow` was killed, and another speaks for the member since. What the first one had stays cut off.
func TestMemberRuns_OfACopyThatIsGone(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	var made []string
	for range 2 {
		id := b.create(me, hi)
		b.goOn(id, domain.Preparing)
		made = append(made, id)
	}
	at, err := b.store.Place(t.Context(), "")
	require.NoError(t, err)
	page := func(query string) (map[string]any, any) {
		t.Helper()
		status, out := b.call(b.admin(), "GET", membersPath+"/"+at.ID+"/runs?limit=1"+query, "", "")
		require.Equal(t, 200, status, out)
		return out["runs"].([]any)[0].(map[string]any), out["next_cursor"]
	}
	first, next := page("")
	require.Equal(t, made[1], first["run"])
	require.Equal(t, "placed", first["state"])
	last, next := page("&cursor=" + next.(string))
	require.Equal(t, made[0], last["run"])
	require.Nil(t, next)
	b.clock.Add(2 * time.Minute)
	member, _, err := b.store.Speak(t.Context(), "test", "cpy_b", time.Minute)
	require.NoError(t, err)
	require.Equal(t, at.ID, member)
	first, _ = page("")
	require.Equal(t, "cut_off", first["state"])
	require.NotNil(t, first["surely_ended_at"])
}

// A backup of three days ago, and an administrator signs a new round before the leader calls. The age of the backup counts all
// the same, also when it holds no word of a leader.
func TestRestored_ANewRoundHidesNoAge(t *testing.T) {
	for name, row := range map[string]bool{"with its row": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			c := openClusters(t)
			m, _ := c.controller(true)
			made := c.ask(c.person(), 1, hi)
			_, code := m.open()
			require.Empty(t, code)
			if !row {
				c.write("DELETE FROM gleipnir_leading")
			}
			c.clock.Add(72 * time.Hour)
			c.me = c.admin()
			c.change(m.id, members.Change{NewRound: true})
			m.round, m.seen = 2, anotherLife
			c.server.Twice(true)
			_, code = m.take(1)
			require.Equal(t, "restored", code)
			_, code = m.restore(map[string]any{"log_whole_since": c.clock.Now().Add(-100 * time.Hour).UTC().Format(time.RFC3339)})
			require.Empty(t, code)
			state, _ := c.state(made[0])
			require.Equal(t, "interrupted", state)
			require.Equal(t, []string{"queued", "interrupted"}, c.states(made[0]))
			a, code := m.take(1)
			require.Empty(t, code)
			require.Empty(t, a.Runs)
		})
	}
}

// backup keeps all tables as they are, and gives what puts them back.
func (c *clusters) backup() (putBack func()) {
	c.t.Helper()
	rows, err := c.store.DB.Query(c.t.Context(), rq.Strong, rq.Stmt{SQL: `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gleipnir\_%' ESCAPE '\'`})
	require.NoError(c.t, err)
	var stmts []rq.Stmt
	for rows.Next() {
		var name string
		require.NoError(c.t, rows.Scan(&name))
		if strings.HasSuffix(name, "_migrations") || strings.HasPrefix(name, "gleipnir_old_") {
			continue
		}
		c.write("DROP TABLE IF EXISTS gleipnir_old_" + name)
		c.write("CREATE TABLE gleipnir_old_" + name + " AS SELECT * FROM " + name)
		stmts = append(stmts, rq.Stmt{SQL: "DELETE FROM " + name}, rq.Stmt{SQL: "INSERT INTO " + name + " SELECT * FROM gleipnir_old_" + name})
	}
	return func() {
		c.t.Helper()
		_, err := c.store.DB.Exec(c.t.Context(), stmts...)
		require.NoError(c.t, err)
	}
}

// A backup is made while a restore is open. Then the restore ends, runs are created, taken, run and end, and that backup is put back.
func TestRestored_ABackupFromTheMiddle(t *testing.T) {
	c := openClusters(t)
	m, _ := c.controller(true)
	who := c.person()
	_, code := m.take(1)
	require.Empty(t, code)
	since := func(more map[string]any) map[string]any {
		held := map[string]any{"log_whole_since": c.clock.Now().Add(-100 * time.Hour).UTC().Format(time.RFC3339)}
		for k, v := range more {
			held[k] = v
		}
		return held
	}
	m.seen = anotherLife
	_, code = m.take(1)
	require.Equal(t, "restored", code)
	c.clock.Add(time.Minute)
	made := c.ask(who, 2, hi)
	again := c.backup()
	c.server.Twice(true)

	// While the restore is open the leader calls on with the same count. That marks nothing anew.
	c.clock.Add(72 * time.Hour)
	first := m.waits()
	require.Equal(t, first, m.waits())
	_, code = m.restore(since(nil))
	require.Empty(t, code)
	state, _ := c.state(made[0])
	require.Equal(t, "queued", state, "it was created after the restore began")
	a, code := m.take(1)
	require.Empty(t, code)
	require.Equal(t, made[:1], a.ids())
	require.Empty(t, m.place(made[0], 1))
	require.Empty(t, m.say("ended", made[0], 1, 1))
	c.clock.Add(72 * time.Hour)

	c.server.Twice(false)
	again()
	c.server.Twice(true)
	second := m.waits()
	require.NotEqual(t, first, second)
	require.Equal(t, second, m.waits())
	// A call for the restore that is over comes late.
	require.Equal(t, "restored", m.ask("POST", "restored", m.lead(since(map[string]any{"restore": first, "runs": made})), nil))
	require.Equal(t, second, m.waits())
	_, code = m.restore(since(nil))
	require.Empty(t, code)
	for _, id := range made {
		state, cause := c.state(id)
		require.Equal(t, "interrupted", state)
		require.Equal(t, domain.RestoredCause, cause)
		require.Equal(t, []string{"queued", "interrupted"}, c.states(id))
	}
	after := c.ask(c.person(), 1, hi)
	a, code = m.take(5)
	require.Empty(t, code)
	require.Equal(t, after, a.ids())
}

// Neither a leader that lies about its count, nor a copy of the program whose clock was days ahead, keeps the next one out.
func TestTake_NeitherALieNorAClockBlocksTheNext(t *testing.T) {
	c := openClusters(t)
	m, e := c.controller(true)
	made := c.ask(c.person(), 3, hi)
	a, code := m.take(1)
	require.Empty(t, code)
	life, _, _ := strings.Cut(a.Seen, ".")
	since := map[string]any{"log_whole_since": c.clock.Now().Add(-100 * time.Hour).UTC().Format(time.RFC3339), "runs": made[:1]}
	m.seen = life + ".999999999999999"
	_, code = m.restore(since)
	require.Empty(t, code)
	_, code = m.take(1)
	require.Empty(t, code)

	c.clock.Add(48 * time.Hour)
	_, code = m.take(1)
	require.Empty(t, code)
	c.clock.Add(-48 * time.Hour)
	two, _ := c.controller(true, e)
	for range 5 {
		_, code = two.take(1)
		require.Empty(t, code)
	}

	// A moment that is still to come says nothing of the age of a backup, so all its runs end.
	c.write("UPDATE gleipnir_leading SET lived_at = ?", c.clock.Now().Add(48*time.Hour).UnixMilli())
	last := c.ask(c.person(), 1, hi)[0]
	two.seen = anotherLife
	since["runs"] = made
	_, code = two.restore(since)
	require.Empty(t, code)
	state, _ := c.state(last)
	require.Equal(t, "interrupted", state)
}

// The database is put back to an earlier moment, and the leader brings it up to its log.
func TestRestored(t *testing.T) {
	for name, old := range map[string]bool{"a new backup": false, "a backup older than the log knows": true} {
		t.Run(name, func(t *testing.T) {
			c := openClusters(t)
			m, _ := c.controller(true)
			who := c.person()
			made := c.ask(who, 6, hi)
			_, _ = m.take(3) // 0, 1 and 2
			require.Empty(t, m.place(made[0], 1))
			require.Empty(t, m.place(made[1], 2))
			// The backup was made before the last call.
			c.write("UPDATE gleipnir_leading SET takes = takes - 1")
			c.server.Twice(true)
			_, code := m.take(5)
			require.Equal(t, "restored", code)
			require.Equal(t, "restored", m.place(made[2], 3))
			after := c.ask(who, 1, hi)[0]
			gone, since := ids.New("run"), c.clock.Now().Add(-time.Hour)
			if old {
				since = c.clock.Now().Add(time.Second)
			}
			held := map[string]any{"log_whole_since": since.UTC().Format(time.RFC3339Nano), "runs": []string{made[2]},
				"placements": []openPlacement{{made[0], m.id, "1.1"}, {made[3], m.id, "1.7"}, {gone, m.id, "1.8"}}, "ended": []string{made[1], made[4]}}
			before := m.seen
			unknown, code := m.restore(held)
			require.Empty(t, code)
			require.Equal(t, []string{gone}, unknown)
			require.NotEqual(t, before, m.seen)
			// The same call again, and one that comes late, change nothing.
			require.Empty(t, m.ask("POST", "restored", m.lead(held), nil))
			want := map[string]string{made[0]: "preparing", made[1]: "interrupted", made[2]: "queued", made[3]: "preparing", made[4]: "interrupted",
				made[5]: "queued", after: "queued"}
			events := map[string][]string{made[0]: {"queued", "preparing"}, made[1]: {"queued", "preparing", "interrupted"}, made[2]: {"queued"},
				made[3]: {"queued", "preparing"}, made[4]: {"queued", "interrupted"}, made[5]: {"queued"}, after: {"queued"}}
			waiting := []string{made[5], after}
			if old {
				want[made[5]], waiting = "interrupted", waiting[1:]
				events[made[5]] = []string{"queued", "interrupted"}
			}
			for id, state := range want {
				got, cause := c.state(id)
				require.Equal(t, state, got, id)
				require.Equal(t, state == "interrupted", cause == domain.RestoredCause)
				require.Equal(t, events[id], c.states(id))
			}
			a, code := m.take(5)
			require.Empty(t, code)
			require.Equal(t, waiting, a.ids())
			require.Empty(t, m.place(made[2], 9))
			for _, bad := range []map[string]any{{"runs": []string{"a"}}, {"ended": []string{"a"}}, {"placements": []openPlacement{{made[0], m.id, "2.1"}}}, {"log_whole_since": nil}} {
				for k, v := range bad {
					held[k] = v
				}
				require.Equal(t, "invalid_request", m.ask("POST", "restored", m.lead(held), nil))
			}
		})
	}
}

// tell reports a state and gives the code of an error and the cause to stop for.
func (m *controller) tell(run string, position int64, state, cause string, exit ...int) (code, stop string) {
	m.c.t.Helper()
	body := map[string]any{"state": state}
	if cause != "" {
		body["cause"] = cause
	}
	if len(exit) > 0 {
		body["exit_status"] = exit[0]
	}
	var out struct{ Stop string }
	code = m.ask("POST", fmt.Sprintf("runs/%s/%d.%d/state", run, m.round, position), body, &out)
	return code, out.Stop
}

func TestReport(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	me := c.person()
	m, _ := c.controller(true)
	made := c.ask(me, 4, hi)
	_, code := m.take(4)
	require.Empty(t, code)
	code, _ = m.tell(made[0], 1, "running", "")
	require.Equal(t, "not_placed", code)
	for i, id := range made {
		require.Empty(t, m.place(id, int64(i+1)))
	}
	told := func(run string, position int64, state, cause string, exit ...int) string {
		t.Helper()
		code, stop := m.tell(run, position, state, cause, exit...)
		require.Empty(t, code)
		return stop
	}

	// A call that is late or sent twice changes nothing, and what was skipped is passed.
	require.Empty(t, told(made[0], 1, "preparing", ""))
	require.Empty(t, told(made[0], 1, "running", ""))
	require.Empty(t, told(made[0], 1, "starting", ""))
	require.Empty(t, told(made[0], 1, "completed", "The command ended with the status 0.", 0))
	require.Empty(t, told(made[0], 1, "interrupted", "Too late."))
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "ending", "completed"}, c.states(made[0]))
	state, cause := c.state(made[0])
	require.Equal(t, "completed", state)
	require.Equal(t, "The command ended with the status 0.", cause)

	// The first word may be the end: of a command that ran, and of a run that was never made.
	told(made[1], 2, "failed", "The command ended with the status 3.", 3)
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "ending", "failed"}, c.states(made[1]))
	var exit int64
	require.NoError(t, c.store.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT exit_status FROM gleipnir_runs WHERE id = ?", Args: []any{made[1]}}, &exit))
	require.EqualValues(t, 3, exit)
	told(made[2], 3, "failed", "level_unavailable")
	require.Equal(t, []string{"queued", "preparing", "failed"}, c.states(made[2]))

	// The owner stops one. It is the member that ends it.
	told(made[3], 4, "running", "")
	_, _ = c.call(me, "POST", runs+"/"+made[3]+"/stop", "", "")
	require.Equal(t, domain.StoppedCause, told(made[3], 4, "running", ""))
	state, _ = c.state(made[3])
	require.Equal(t, "running", state)
	require.Empty(t, told(made[3], 4, "interrupted", domain.StoppedCause))
	state, _ = c.state(made[3])
	require.Equal(t, "interrupted", state)
}

func TestReport_Refused(t *testing.T) {
	c := openClusters(t)
	me := c.person()
	m, _ := c.controller(true)
	id := c.ask(me, 1, hi)[0]
	_, _ = m.take(1)
	require.Empty(t, m.place(id, 1))
	for name, say := range map[string]func() (string, string){
		"no end without a cause":     func() (string, string) { return m.tell(id, 1, "failed", "") },
		"no cause without an end":    func() (string, string) { return m.tell(id, 1, "running", "why") },
		"a line break":               func() (string, string) { return m.tell(id, 1, "failed", "a\nb") },
		"too long":                   func() (string, string) { return m.tell(id, 1, "failed", strings.Repeat("a", 2049)) },
		"completed with a status":    func() (string, string) { return m.tell(id, 1, "completed", "why", 1) },
		"completed without one":      func() (string, string) { return m.tell(id, 1, "completed", "why") },
		"interrupted with a status":  func() (string, string) { return m.tell(id, 1, "interrupted", "why", 1) },
		"a status that no shell has": func() (string, string) { return m.tell(id, 1, "failed", "why", 256) },
		"back to the queue":          func() (string, string) { return m.tell(id, 1, "queued", "") },
	} {
		code, _ := say()
		require.Equal(t, "invalid_request", code, name)
	}
	code, _ := m.tell(id, 2, "running", "")
	require.Equal(t, "not_placed", code, "another number")
	require.Equal(t, []string{"queued", "preparing"}, c.states(id))
}

// A run goes on when a new round begins, and its end is taken under the old number.
func TestReport_AfterANewRound(t *testing.T) {
	c := openClusters(t)
	me := c.person()
	m, e := c.controller(true)
	id := c.ask(me, 1, hi)[0]
	_, _ = m.take(1)
	require.Empty(t, m.place(id, 1))
	c.change(e.ID, members.Change{NewRound: true})
	code, _ := m.tell(id, 1, "interrupted", "The machine is gone.")
	require.Empty(t, code)
	state, _ := c.state(id)
	require.Equal(t, "interrupted", state)

	other, _ := c.controller(true, e)
	other.round = m.round
	code, _ = other.tell(id, 1, "running", "")
	require.Equal(t, "not_placed", code, "it is not the run of this member")
}
