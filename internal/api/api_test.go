package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/filestest"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func init() { authz.RegisterRole("admin", MayCreate, MayGiveKeys, MayRead, MayControl, MayManage) }

const (
	runs = "/gleipnir/v1/runs"
	hi   = `{"kind":"command","level":"normal","image":"standard","command":["sh","-c","echo hi"],"limits":{"time_seconds":60}}`
)

// says holds the settings of a test.
type says struct {
	level  string
	levels map[string]string
	// origins are the programs, by the clients of their keys.
	origins map[string]string
}

func (s *says) Text(string) string {
	if s.level == "" {
		return domain.LevelNormal
	}
	return s.level
}

func (s *says) Map(name string) map[string]string {
	if name == Origins {
		return s.origins
	}
	return s.levels
}

type bench struct {
	t      *testing.T
	store  *store.Store
	files  *filestest.Store
	server *rqtest.Server
	issuer *testkit.Issuer
	clock  *testkit.FakeClock
	url    string
	// handlers can be changed before the first call.
	handlers *Handlers
	says     says
	// acts is the user that a key names in the call.
	acts string
}

func open(t *testing.T) *bench {
	t.Helper()
	db, server := rqtest.Open(t)
	clk := testkit.Clock(time.Now())
	c := testkit.Cache(clk)
	b := &bench{t: t, files: &filestest.Store{}, server: server, clock: clk, issuer: testkit.NewIssuer(t, c, clk)}
	b.store = &store.Store{DB: db, Tenant: b.issuer.Tenant, Clock: clk}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "gleipnir", Cache: c, Clock: clk}, BaseURL: b.issuer.Base,
		InstallState: func(context.Context) (string, error) { return install.Installed, nil }, Verifier: b.issuer.Verifier()})
	b.handlers = &Handlers{Store: b.store, Files: b.files, Settings: &b.says}
	b.handlers.Routes(rt)
	web := httptest.NewServer(rt.Public())
	t.Cleanup(web.Close)
	b.url = web.URL
	return b
}

func (b *bench) place() {
	b.t.Helper()
	require.NoError(b.t, b.store.EnsurePlace(b.t.Context(), store.Place{Kind: "test", Name: "test"}))
}

func (b *bench) admin() string { return b.issuer.Token(b.t, map[string]any{"role": "admin"}) }

func (b *bench) call(token, method, path, key, body string) (int, map[string]any) {
	b.t.Helper()
	r, err := http.NewRequestWithContext(b.t.Context(), method, b.url+path, strings.NewReader(body))
	require.NoError(b.t, err)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if b.acts != "" {
		r.Header.Set("odin-user", b.acts)
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	res, err := http.DefaultClient.Do(r)
	require.NoError(b.t, err)
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	require.NoError(b.t, err)
	apitest.Answer(b.t, method, path, res.StatusCode, raw)
	var out map[string]any
	require.NoError(b.t, json.Unmarshal(raw, &out), string(raw))
	return res.StatusCode, out
}

func (b *bench) refused(want string, status int, token, method, path, key, body string) map[string]any {
	b.t.Helper()
	got, out := b.call(token, method, path, key, body)
	e, _ := out["error"].(map[string]any)
	require.Equal(b.t, want, e["code"], body)
	require.Equal(b.t, status, got)
	require.Regexp(b.t, "^rqs_", e["request_id"])
	return e
}

func TestCreate(t *testing.T) {
	apitest.Fields(t, "POST", runs, domain.Request{})
	b := open(t)
	me := b.admin()
	b.refused("no_place", 503, me, "POST", runs, "a", hi)
	b.place()
	status, first := b.call(me, "POST", runs, "a", hi)
	require.Equal(t, 201, status)
	require.Equal(t, "queued", first["state"])
	require.Nil(t, first["cause"])
	// Without a level it is the place's, and the order of the fields does not count.
	status, short := b.call(me, "POST", runs, "b", `{"command":["true"],"image":"standard","kind":"command"}`)
	require.Equal(t, 201, status)
	require.Equal(t, "normal", short["level"])
	require.Equal(t, map[string]any{"time_seconds": 3600.0}, short["limits"])

	status, again := b.call(me, "POST", runs, "a", strings.ReplaceAll(hi, ",", " , "))
	require.Equal(t, 201, status)
	require.Equal(t, first, again)
	b.refused("idempotency_conflict", 409, me, "POST", runs, "a", strings.Replace(hi, "hi", "ho", 1))
	_, list := b.call(me, "GET", runs, "", "")
	require.Len(t, list["runs"], 2)

	for field, body := range map[string]string{
		"kind": strings.Replace(hi, `"command","l`, `"agent","l`, 1), "level": strings.Replace(hi, "normal", "other", 1),
		"image": strings.Replace(hi, "standard", "a/other:1", 1), "privileged": strings.Replace(hi, "{", `{"privileged":true,`, 1),
		"limits.time_seconds": strings.Replace(hi, "60", "0", 1), "place": strings.Replace(hi, "{", `{"place":"plc_no",`, 1),
	} {
		e := b.refused("invalid_request", 400, me, "POST", runs, "c", body)
		require.Equal(t, map[string]any{"field": field}, e["details"])
	}
	for _, key := range []string{"", strings.Repeat("k", 129), "a b"} {
		b.refused("invalid_request", 400, me, "POST", runs, key, hi)
	}
}

func TestRead_ListAndEvents(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	var made []any
	for _, k := range []string{"1", "2", "3"} {
		_, r := b.call(me, "POST", runs, k, hi)
		made = append(made, r)
		b.clock.Add(time.Second)
	}
	_, page := b.call(me, "GET", runs+"?limit=2", "", "")
	require.Equal(t, []any{made[2], made[1]}, page["runs"])
	_, page = b.call(me, "GET", runs+"?limit=2&cursor="+page["next_cursor"].(string), "", "")
	require.Equal(t, []any{made[0]}, page["runs"])
	require.Nil(t, page["next_cursor"])

	id := made[0].(map[string]any)["id"].(string)
	status, one := b.call(me, "GET", runs+"/"+id, "", "")
	require.Equal(t, 200, status)
	require.Equal(t, made[0], one)
	b.goOn(id, domain.Preparing, domain.Starting, domain.Running)
	on := storetest.On(t, b.store, "test", id)
	require.NoError(t, files.PutPiece(t.Context(), b.files, files.Pieces(files.Of(id), on.Number),
		[]domain.Event{{Position: 5, Type: "output", Stream: "stdout", Data: []byte("hi\n")}, {Position: 6, Type: "gap", Bytes: 9}}))
	_, all := b.call(me, "GET", runs+"/"+id+"/events", "", "")
	require.Len(t, all["events"], 6)
	_, rest := b.call(me, "GET", runs+"/"+id+"/events?after=4&limit=1", "", "")
	e := rest["events"].([]any)
	require.Len(t, e, 1)
	require.Equal(t, "aGkK", e[0].(map[string]any)["data"])
	require.Equal(t, 5.0, e[0].(map[string]any)["position"])
	for _, bad := range []string{"?limit=0", "?limit=201", "?cursor=%20", "?cursor=e30"} {
		b.refused("invalid_request", 400, me, "GET", runs+bad, "", "")
	}
	for _, bad := range []string{"?after=-1", "?after=x", "?limit=0"} {
		b.refused("invalid_request", 400, me, "GET", runs+"/"+id+"/events"+bad, "", "")
	}
}

func TestStop_Twice(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	_, r := b.call(me, "POST", runs, "a", hi)
	at := runs + "/" + r["id"].(string) + "/stop"
	status, first := b.call(me, "POST", at, "", "")
	require.Equal(t, 200, status)
	require.Equal(t, "interrupted", first["state"])
	require.Equal(t, domain.StoppedCause, first["cause"])
	b.clock.Add(time.Second)
	_, again := b.call(me, "POST", at, "", "")
	require.Equal(t, first, again)
}

func TestKey_WhoseRunsTheyAre(t *testing.T) {
	b := open(t)
	b.place()
	scopes := []string{MayCreate, MayRead, MayControl}
	alone := b.issuer.Key(t, scopes...)
	status, r := b.call(alone, "POST", runs, "a", hi)
	require.Equal(t, 201, status)
	require.Regexp(t, "^key_", r["owner"])
	at := runs + "/" + r["id"].(string)
	for _, other := range []string{b.issuer.Key(t, scopes...), b.admin()} {
		b.refused("not_found", 404, other, "GET", at, "", "")
		b.refused("not_found", 404, other, "GET", at+"/events", "", "")
		b.refused("not_found", 404, other, "POST", at+"/stop", "", "")
		_, list := b.call(other, "GET", runs, "", "")
		require.Empty(t, list["runs"])
	}
	status, _ = b.call(alone, "POST", at+"/stop", "", "")
	require.Equal(t, 200, status)

	// The runs of a key with a client are the client's, so the next key of the client has them too, and another client does not.
	client := map[string]any{"client": ids.New("kcl")}
	status, r = b.call(b.issuer.KeyWith(t, client, scopes...), "POST", runs, "a", hi)
	require.Equal(t, 201, status)
	require.Equal(t, client["client"], r["owner"])
	at = runs + "/" + r["id"].(string)
	status, _ = b.call(b.issuer.KeyWith(t, client, scopes...), "GET", at, "", "")
	require.Equal(t, 200, status)
	b.refused("not_found", 404, b.issuer.KeyWith(t, map[string]any{"client": ids.New("kcl")}, scopes...), "GET", at, "", "")
	b.refused("not_found", 404, alone, "GET", at, "", "")

	// A key that names a user: the runs are the user's, and the user's role decides.
	acting := b.issuer.Key(t, append(scopes, "act_for_user")...)
	admin, plain := ids.New("usr"), ids.New("usr")
	b.issuer.User(t, admin, map[string]any{"role": "admin"})
	b.issuer.User(t, plain, nil)
	b.acts = admin
	status, r = b.call(acting, "POST", runs, "a", hi)
	require.Equal(t, 201, status)
	require.Equal(t, admin, r["owner"])
	at = runs + "/" + r["id"].(string)
	b.acts = plain
	b.refused("forbidden", 403, acting, "POST", runs, "b", hi)
	b.refused("forbidden", 403, acting, "GET", runs, "", "")
	b.refused("forbidden", 403, acting, "GET", at, "", "")
	b.refused("forbidden", 403, acting, "GET", at+"/events", "", "")
	b.refused("forbidden", 403, acting, "POST", at+"/stop", "", "")
	b.acts = ""
	b.refused("not_found", 404, acting, "GET", at, "", "")
	status, _ = b.call(b.issuer.Token(t, map[string]any{"role": "admin", "sub": admin}), "GET", at, "", "")
	require.Equal(t, 200, status)
}

func TestCallers_WhoIsRefused(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	_, r := b.call(me, "POST", runs, "a", hi)
	id := r["id"].(string)
	routes := [][2]string{{"POST", runs}, {"GET", runs}, {"GET", runs + "/" + id}, {"POST", runs + "/" + id + "/stop"}, {"GET", runs + "/" + id + "/events"}}
	scopes := []string{MayCreate, MayRead, MayControl}
	owner := r["owner"].(string)
	b.issuer.User(t, owner, map[string]any{"role": "admin"})
	callers := map[string]string{
		"a user":                b.issuer.Token(t, nil),
		"a developer":           b.issuer.Token(t, map[string]any{"role": "developer"}),
		"another application":   b.issuer.AppToken(t, map[string]any{"sub": owner, "role": "admin"}, scopes...),
		"a key without a scope": b.issuer.Key(t, "gleipnir.other"),
		"a key of the owner":    b.issuer.KeyWith(t, map[string]any{"user": owner}, scopes...),
	}
	for _, route := range routes {
		b.refused("missing_credentials", 401, "", route[0], route[1], "z", hi)
		b.refused("invalid_token", 401, "no", route[0], route[1], "z", hi)
		for who, token := range callers {
			t.Run(who+" "+route[0]+" "+route[1], func(*testing.T) { b.refused("forbidden", 403, token, route[0], route[1], "z", hi) })
		}
	}
	// Another administrator does not learn that the run is there.
	for _, route := range routes[2:] {
		b.refused("not_found", 404, b.admin(), route[0], route[1], "", "")
		b.refused("not_found", 404, me, route[0], strings.Replace(route[1], id, ids.New("run"), 1), "", "")
		b.refused("not_found", 404, me, route[0], strings.Replace(route[1], id, "x", 1), "", "")
	}
	_, list := b.call(b.admin(), "GET", runs, "", "")
	require.Empty(t, list["runs"])
	_, still := b.call(me, "GET", runs+"/"+id, "", "")
	require.Equal(t, "queued", still["state"])

	b.server.Down(true)
	b.refused("store_unavailable", 503, me, "GET", runs, "", "")
}

// A caller says what to run and never how the cluster does it.
func TestCreate_NothingOfTheCluster(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	for _, more := range []string{`"pod_template":{}`, `"podTemplate":{}`, `"labels":{"a":"b"}`, `"annotations":{"a":"b"}`, `"runtime_class":"a"`, `"namespace":"a"`,
		`"node":"a"`, `"limits":{"time_seconds":60,"cpu":"1"}`} {
		b.refused("invalid_request", 400, me, "POST", runs, ids.New("run"), `{"kind":"command","image":"standard","command":["true"],`+more+`}`)
	}
	for _, image := range []string{"example.com/a:1", "standard@sha256:0", "a/b"} {
		b.refused("invalid_request", 400, me, "POST", runs, ids.New("run"), `{"kind":"command","image":"`+image+`","command":["true"]}`)
	}
	status, _ := b.call(me, "POST", runs, ids.New("run"), `{"kind":"command","image":"standard","command":["true"]}`)
	require.Equal(t, 201, status)
}
