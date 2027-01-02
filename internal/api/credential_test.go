package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/cred"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

const reaching = `{"kind":"command","image":"standard","command":["true"],"scopes":["huginn.call","muninn.user"]}`

// heimdall is a stand-in that gives t1, t2 and so on, and takes only the last one of a run, or the token of a user, for a new one.
type heimdall struct {
	mu      sync.Mutex
	given   int
	last    map[string]string
	ended   []string
	refuses string
	seconds int
	bodies  []map[string]any
	// parent is the credential of a run that may start runs, and callers who asked for each body.
	parent  string
	callers []string
}

func (h *heimdall) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	say := func(status int, v any) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	caller := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if caller != "the-key" && caller != h.parent {
		say(401, map[string]any{"error": map[string]any{"code": "unauthorized"}})
		return
	}
	if r.Method == http.MethodDelete {
		run := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		h.ended = append(h.ended, run)
		delete(h.last, run)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	var in map[string]any
	_ = json.NewDecoder(r.Body).Decode(&in)
	h.bodies, h.callers = append(h.bodies, in), append(h.callers, caller)
	run := in["run"].(string)
	if was, again := h.last[run]; h.refuses != "" || again && in["subject_token"] != was {
		say(403, map[string]any{"error": map[string]any{"code": h.refuses + "forbidden"}})
		return
	}
	h.given++
	h.last[run] = "t" + string(rune('0'+h.given))
	say(201, map[string]any{"token": h.last[run], "scopes": in["scopes"], "expires_in": h.seconds})
}

// plainKeys seals so that a test can read it, and opens only at the same place.
type plainKeys struct{}

func (plainKeys) Seal(_ context.Context, key string, b []byte, aad string) (string, error) {
	return "sealed|" + key + "|" + aad + "|" + string(b), nil
}

func (plainKeys) Open(_ context.Context, key, sealed, aad string) ([]byte, error) {
	rest, ok := strings.CutPrefix(sealed, "sealed|"+key+"|"+aad+"|")
	if !ok {
		return nil, context.Canceled
	}
	return []byte(rest), nil
}

func (b *bench) reaches() (*heimdall, *cred.Keeper) {
	h := &heimdall{last: map[string]string{}, seconds: 3600}
	srv := httptest.NewServer(h)
	b.t.Cleanup(srv.Close)
	k := &cred.Keeper{Keys: plainKeys{}, Table: b.store, Tenant: b.store.Tenant, Heimdall: cred.Heimdall{Base: srv.URL,
		Key: func(context.Context) ([]byte, error) { return []byte("the-key"), nil }}}
	b.handlers.Credentials, b.handlers.Address = k, func() string { return "https://odin.example.com" }
	return h, k
}

func (b *bench) sealed(run string) *string {
	b.t.Helper()
	var out *string
	require.NoError(b.t, b.store.DB.QueryOne(b.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT credential FROM gleipnir_runs WHERE id = ?", Args: []any{run}}, &out))
	return out
}

func TestCredential_FromTheCreateToTheCluster(t *testing.T) {
	c := openClusters(t)
	h, k := c.reaches()
	me := c.person()
	m, _ := c.controller(true)

	id := c.ask(me, 1, reaching)[0]
	require.Equal(t, me, h.bodies[0]["subject_token"])
	require.Equal(t, []any{"huginn.call", "muninn.user"}, h.bodies[0]["scopes"])
	require.Equal(t, id, h.bodies[0]["run"])
	status, shown := c.call(me, "GET", runs+"/"+id, "", "")
	require.Equal(t, 200, status)
	require.Equal(t, []any{"huginn.call", "muninn.user"}, shown["scopes"])
	require.EqualValues(t, 3300, shown["limits"].(map[string]any)["time_seconds"])
	require.NotContains(t, shown, "credential")

	path := "runs/" + id + "/1.1/"
	require.Equal(t, "not_placed", m.ask("POST", path+"credential", nil, nil), "nobody has the run yet")
	_, code := m.take(1)
	require.Empty(t, code)
	require.Empty(t, m.place(id, 1))
	var needs struct{ Installation string }
	require.Empty(t, m.ask("GET", path+"needs", nil, &needs))
	require.Equal(t, "https://odin.example.com", needs.Installation)
	require.Equal(t, "not_placed", m.ask("POST", "runs/"+id+"/1.2/credential", nil, nil), "another number")

	var got struct {
		Token   string
		Seconds int `json:"expires_in"`
	}
	require.Empty(t, m.ask("POST", path+"credential", nil, &got))
	require.Equal(t, "t2", got.Token, "it is a fresh one")
	require.InDelta(t, 3600, got.Seconds, 5)
	require.Empty(t, m.started(id, 1))
	require.Empty(t, m.ask("POST", path+"credential", nil, &got), "a controller that began anew asks again")
	require.Equal(t, "t3", got.Token)

	code, _ = m.tell(id, 1, "running", "")
	require.Empty(t, code)
	require.Equal(t, "run_started", m.ask("POST", path+"credential", nil, nil))

	require.NoError(t, k.Look(t.Context()))
	require.Empty(t, h.ended)
	code, _ = m.tell(id, 1, "completed", "The command ended with the status 0.", 0)
	require.Empty(t, code)
	require.NotNil(t, c.sealed(id))
	require.NoError(t, k.Look(t.Context()))
	require.Equal(t, []string{id}, h.ended)
	require.Nil(t, c.sealed(id))
	require.NoError(t, k.Look(t.Context()))
	require.Len(t, h.ended, 1)
}

func TestCredential_OfARunThatWaits(t *testing.T) {
	c := openClusters(t)
	h, k := c.reaches()
	me := c.person()
	m, _ := c.controller(true)
	h.seconds = 600
	id := c.ask(me, 1, reaching)[0]
	h.seconds = 3600
	require.NoError(t, k.Look(t.Context()))
	require.Equal(t, "t2", h.last[id], "it is renewed before its end")
	require.NoError(t, k.Look(t.Context()))
	require.Equal(t, 2, h.given, "and then left alone")

	// Its user was suspended.
	_, code := m.take(1)
	require.Empty(t, code)
	require.Empty(t, m.place(id, 1))
	require.Empty(t, m.needs(id, 1))
	h.refuses = "user_"
	require.Equal(t, "credential_ended", m.ask("POST", "runs/"+id+"/1.1/credential", nil, nil))
}

func TestCredential_Refused(t *testing.T) {
	c := openClusters(t)
	h, _ := c.reaches()
	me := c.person()
	c.controller(true)
	for body, want := range map[string]string{
		`"scopes":["no scope"]`:                                   "invalid_request",
		`"scopes":["huginn.call","huginn.call"]`:                  "invalid_request",
		`"scopes":["huginn.call"],"limits":{"time_seconds":3301}`: "invalid_request",
		`"scopes":["huginn.call"],"limits":{"time_seconds":3600}`: "invalid_request",
		`"scopes":["` + strings.Repeat("a", 5000) + `.b"]`:        "invalid_request",
	} {
		c.refused(want, 400, me, "POST", runs, ids.New("key"), `{"kind":"command","image":"standard","command":["true"],`+body+`}`)
	}
	require.Empty(t, h.bodies)
	h.refuses = "scope_"
	e := c.refused("scopes_refused", 403, me, "POST", runs, ids.New("key"), reaching)
	require.Equal(t, "scope_forbidden", e["details"].(map[string]any)["reason"])
	h.refuses = ""
	c.handlers.Credentials.(*cred.Keeper).Heimdall.Key = func(context.Context) ([]byte, error) { return nil, nil }
	e = c.refused("scopes_refused", 403, me, "POST", runs, ids.New("key"), reaching)
	require.Equal(t, "no_key_of_the_service", e["details"].(map[string]any)["reason"])
	c.handlers.Credentials.(*cred.Keeper).Heimdall = cred.Heimdall{Base: "http://127.0.0.1:1", Key: func(context.Context) ([]byte, error) { return []byte("k"), nil }}
	c.refused("credential_unavailable", 503, me, "POST", runs, ids.New("key"), reaching)
	_, list := c.call(me, "GET", runs, "", "")
	require.Empty(t, list["runs"], "no run was written")
}

func TestCredential_OfAChild(t *testing.T) {
	c := openClusters(t)
	h, k := c.reaches()
	me := ids.New("usr")
	m, _ := c.controller(true)
	began := func(key, scopes string) (string, string) {
		status, out := c.call(c.issuer.Token(t, map[string]any{"role": "admin", "sub": me}), "POST", runs, key,
			`{"kind":"command","image":"standard","command":["true"],"scopes":[`+scopes+`]}`)
		require.Equal(t, 201, status, out)
		id := out["id"].(string)
		return id, c.issuer.Run(t, me, id, nil, MayCreate, MayRead)
	}
	body := func(scopes string) string {
		return `{"kind":"command","image":"standard","command":["true"],"limits":{"time_seconds":60},"scopes":[` + scopes + `]}`
	}
	h.seconds = 600
	parent, its := began("1", `"gleipnir.run.create","heimdall.run.issue","huginn.call"`)
	h.parent, h.seconds = its, 500

	status, out := c.call(its, "POST", runs, "1", body(`"huginn.call:mdl_1"`))
	require.Equal(t, 201, status, out)
	id := out["id"].(string)
	require.Equal(t, map[string]any{"run": id, "scopes": []any{"huginn.call:mdl_1"}, "minutes": 9.0}, h.bodies[1], "no longer than the parent")
	require.Equal(t, its, h.callers[1])
	require.NoError(t, k.Look(t.Context()))
	require.NotContains(t, h.ended, id)
	require.Equal(t, 1, strings.Count(strings.Join(h.callers, " "), its), "nobody can renew it")

	_, code := m.take(9)
	require.Empty(t, code)
	require.Empty(t, m.place(id, 1))
	require.Empty(t, m.needs(id, 1))
	var got struct{ Token string }
	before := h.given
	require.Empty(t, m.ask("POST", "runs/"+id+"/1.1/credential", nil, &got))
	require.Equal(t, h.last[id], got.Token)
	require.Equal(t, before, h.given)

	e := c.refused("wider_than_parent", 403, its, "POST", runs, "2", body(`"muninn.user"`))
	require.Equal(t, "scopes", e["details"].(map[string]any)["field"])
	e = c.refused("scopes_refused", 403, its, "POST", runs, "2", body(`"heimdall.run.issue"`))
	require.Equal(t, "child_starts_no_run", e["details"].(map[string]any)["reason"])
	_, other := began("2", `"gleipnir.run.create","huginn.call"`)
	e = c.refused("scopes_refused", 403, other, "POST", runs, "2", body(`"huginn.call"`))
	require.Equal(t, "parent_may_not_issue", e["details"].(map[string]any)["reason"])

	// The credential of the parent is about to end.
	h.parent = ""
	_, err := c.store.DB.Exec(t.Context(), rq.Stmt{SQL: "UPDATE gleipnir_runs SET credential_ends_at = ? WHERE id = ?",
		Args: []any{time.Now().Add(65 * time.Second).UnixMilli(), parent}})
	require.NoError(t, err)
	e = c.refused("scopes_refused", 403, its, "POST", runs, "3", body(`"huginn.call"`))
	require.Equal(t, "ended", e["details"].(map[string]any)["reason"])
}

func TestCredential_ARunWithoutScopesHasNone(t *testing.T) {
	c := openClusters(t)
	h, _ := c.reaches()
	me := c.person()
	m, _ := c.controller(true)
	id := c.withNeeds(m, me, 1, hi)[0]
	require.Equal(t, "not_found", m.ask("POST", "runs/"+id+"/1.1/credential", nil, nil))
	require.Empty(t, h.bodies)
	require.Nil(t, c.sealed(id))
}

func TestCredential_ARepeatedCreateGetsNoSecond(t *testing.T) {
	c := openClusters(t)
	h, _ := c.reaches()
	me := c.person()
	c.controller(true)
	_, first := c.call(me, "POST", runs, "again", reaching)
	_, second := c.call(me, "POST", runs, "again", reaching)
	require.Equal(t, first["id"], second["id"])
	require.Len(t, h.bodies, 1)
}
