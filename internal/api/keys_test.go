package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/cred"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// theWord is the value of a key in these tests.
const theWord = "a-word-for-a-test"

const aKey = `{"name":"model","variable":"MODEL_KEY","host":"api.example.com","header":"x-api-key","methods":["POST"],"paths":["/v1/messages"],"value":"` + theWord + `"}`

func keyed(more string, keys ...string) string {
	return `{"kind":"command","image":"standard","command":["true"],` + more + `"keys":[` + strings.Join(keys, ",") + `]}`
}

// kept is the whole row of a run, as text, and whether it has the values of keys.
func (b *bench) kept(run string) (values *string, rest string) {
	b.t.Helper()
	require.NoError(b.t, b.store.DB.QueryOne(b.t.Context(), rq.Strong, rq.Stmt{SQL: "SELECT key_values, given_keys || command || inputs || marks || request_hash ||" +
		" COALESCE(cause, '') || COALESCE(credential, '') FROM gleipnir_runs WHERE id = ?", Args: []any{run}}, &values, &rest))
	return values, rest
}

func TestKeys_FromTheCreateToTheCluster(t *testing.T) {
	c := openClusters(t)
	h, _ := c.reaches()
	me := c.person()
	m, _ := c.controller(true)

	id := c.ask(me, 1, keyed("", aKey))[0]
	want := map[string]any{"name": "model", "variable": "MODEL_KEY", "host": "api.example.com", "header": "x-api-key", "prefix": "",
		"methods": []any{"POST"}, "paths": []any{"/v1/messages"}}
	status, shown := c.call(me, "GET", runs+"/"+id, "", "")
	require.Equal(t, 200, status)
	require.Equal(t, []any{want}, shown["keys"], "nobody reads a value")
	require.EqualValues(t, 3600, shown["limits"].(map[string]any)["time_seconds"], "a key has no end of its own")
	require.Empty(t, h.bodies, "a key is no credential for the installation")
	values, rest := c.kept(id)
	require.NotNil(t, values)
	require.True(t, strings.HasPrefix(*values, "sealed|odin-gleipnir-credentials|gleipnir_runs/"+c.store.Tenant+"/"+id+"/keys|"))
	require.NotContains(t, rest, theWord)

	path := "runs/" + id + "/1.1/"
	require.Equal(t, "not_placed", m.ask("POST", path+"keys", nil, nil), "nobody has the run yet")
	_, code := m.take(1)
	require.Empty(t, code)
	require.Empty(t, m.place(id, 1))
	var needs map[string]any
	require.Empty(t, m.ask("GET", path+"needs", nil, &needs))
	require.Equal(t, []any{want}, needs["keys"])
	require.NotContains(t, needs, "installation")
	require.Equal(t, "not_placed", m.ask("POST", "runs/"+id+"/1.2/keys", nil, nil), "another number")
	require.Equal(t, "not_found", m.ask("POST", path+"credential", nil, nil), "it has no scopes")
	var got map[string]any
	require.Empty(t, m.ask("POST", path+"keys", nil, &got))
	require.Equal(t, map[string]any{"values": map[string]any{"model": theWord}}, got)
	require.Empty(t, m.started(id, 1))
	require.Empty(t, m.ask("POST", path+"keys", nil, nil), "a controller that began anew asks again")

	code, _ = m.tell(id, 1, "running", "")
	require.Empty(t, code)
	require.Equal(t, "run_started", m.ask("POST", path+"keys", nil, nil))
	values, _ = c.kept(id)
	require.NotNil(t, values)
	code, _ = m.tell(id, 1, "completed", "The command ended with the status 0.", 0)
	require.Empty(t, code)
	values, rest = c.kept(id)
	require.Nil(t, values, "they go with the end")
	require.NotContains(t, rest, theWord)
}

// A run can end in the queue, and it can be given up.
func TestKeys_GoWithEveryEnd(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	for _, states := range [][]domain.State{{domain.Interrupted}, {domain.Preparing, domain.Failed}, {domain.Preparing, domain.Starting, domain.Running, domain.Lost}} {
		// The stand-in of a place is no cluster, so the run gets its value here.
		id := b.create(me, hi)
		_, err := b.store.DB.Exec(t.Context(), rq.Stmt{SQL: "UPDATE gleipnir_runs SET key_values = 'sealed' WHERE id = ?", Args: []any{id}})
		require.NoError(t, err)
		values, _ := b.kept(id)
		require.NotNil(t, values, states)
		storetest.GoOn(t, b.store, "test", id, states...)
		values, _ = b.kept(id)
		require.Nil(t, values, states)
	}
}

func TestKeys_Refused(t *testing.T) {
	b := open(t)
	b.reaches()
	b.place()
	me := b.admin()
	e := b.refused("keys_refused", 403, me, "POST", runs, "1", keyed("", aKey))
	require.Equal(t, "no_cluster", e["details"].(map[string]any)["reason"])

	c := openClusters(t)
	h, _ := c.reaches()
	c.controller(true)
	me = c.person()
	with := func(old, now string) string { return keyed("", strings.Replace(aKey, old, now, 1)) }
	for field, body := range map[string]string{
		"keys[0].value": with(theWord, theWord+`\n`),
		"keys[0].host":  with("api.example.com", "10.0.0.1"),
		"keys[0].paths": with(`"/v1/messages"`, ""),
		"keys[1].name":  keyed("", aKey, aKey),
		"keys":          keyed("", strings.Repeat("{},", 8)+"{}"),
	} {
		e := c.refused("invalid_request", 400, me, "POST", runs, ids.New("key"), body)
		text, err := json.Marshal(e)
		require.NoError(t, err)
		require.Contains(t, string(text), `"`+field+`"`)
		require.NotContains(t, string(text), theWord)
	}
	// The gateway already has something for the calls to the installation.
	there := strings.Replace(aKey, "api.example.com", "odin.example.com", 1)
	c.refused("invalid_request", 400, me, "POST", runs, "1", keyed(`"scopes":["huginn.call"],`, there))
	require.Empty(t, h.bodies)
	c.ask(me, 1, keyed("", there))

	key := c.issuer.KeyWith(t, nil, MayCreate, MayRead)
	status, out := c.call(key, "POST", runs, "1", keyed("", aKey))
	require.Equal(t, 403, status, out)
	status, out = c.call(c.issuer.KeyWith(t, nil, MayCreate, MayGiveKeys), "POST", runs, "1", keyed("", aKey))
	require.Equal(t, 201, status, out)

	c.handlers.Credentials.(*cred.Keeper).Keys = brokenKeys{}
	c.refused("keys_unavailable", 503, me, "POST", runs, ids.New("key"), keyed("", aKey))
}

type brokenKeys struct{}

func (brokenKeys) Seal(context.Context, string, []byte, string) (string, error) {
	return "", errors.New("the key service is away")
}

func (brokenKeys) Open(context.Context, string, string, string) ([]byte, error) {
	return nil, errors.New("the key service is away")
}

func TestKeys_OfARepeatedCreate(t *testing.T) {
	c := openClusters(t)
	c.reaches()
	me := c.person()
	c.controller(true)
	status, first := c.call(me, "POST", runs, "again", keyed("", aKey))
	require.Equal(t, 201, status, first)
	_, second := c.call(me, "POST", runs, "again", keyed("", aKey))
	require.Equal(t, first["id"], second["id"])
	for _, other := range []string{strings.Replace(aKey, theWord, "another-word", 1), strings.Replace(aKey, "/v1/messages", "/v1/**", 1)} {
		c.refused("idempotency_conflict", 409, me, "POST", runs, "again", keyed("", other))
	}
	c.refused("idempotency_conflict", 409, me, "POST", runs, "again", hi)
}

func TestKeys_OfAChild(t *testing.T) {
	c := openClusters(t)
	c.reaches()
	m, _ := c.controller(true)
	second := strings.NewReplacer(`"model"`, `"other"`, "MODEL_KEY", "OTHER_KEY", "api.example", "other.example", theWord, "another-word").Replace(aKey)
	me := ids.New("usr")
	status, out := c.call(c.issuer.Token(t, map[string]any{"role": "admin", "sub": me}), "POST", runs, "1", keyed("", aKey, second))
	require.Equal(t, 201, status, out)
	parent := out["id"].(string)
	its := c.issuer.Run(t, me, parent, nil, MayCreate, MayRead)

	make := func(key, body string) string {
		status, out := c.call(its, "POST", runs, key, body)
		require.Equal(t, http.StatusCreated, status, out)
		return out["id"].(string)
	}
	limits := `"limits":{"time_seconds":60},`
	without, with := make("1", keyed(limits)), make("2", keyed(limits, `{"name":"other","variable":"KEY"}`))
	_, shown := c.call(its, "GET", runs+"/"+without, "", "")
	require.NotContains(t, shown, "keys", "a child gets no key that its create does not name")
	_, shown = c.call(its, "GET", runs+"/"+with, "", "")
	require.Equal(t, []any{map[string]any{"name": "other", "variable": "KEY", "host": "other.example.com", "header": "x-api-key", "prefix": "",
		"methods": []any{"POST"}, "paths": []any{"/v1/messages"}}}, shown["keys"])
	values, _ := c.kept(with)
	require.Nil(t, values, "the value is only with the run that gave it")

	e := c.refused("wider_than_parent", 403, its, "POST", runs, "3", keyed(limits, `{"name":"third"}`))
	require.Equal(t, "keys[0].name", e["details"].(map[string]any)["field"])
	c.refused("invalid_request", 400, its, "POST", runs, "3", keyed(limits, aKey))

	_, code := m.take(9)
	require.Empty(t, code)
	require.Empty(t, m.place(without, 1))
	require.Empty(t, m.place(with, 2))
	require.Empty(t, m.needs(without, 1))
	require.Empty(t, m.needs(with, 2))
	require.Equal(t, "not_found", m.ask("POST", "runs/"+without+"/1.1/keys", nil, nil))
	var got map[string]any
	require.Empty(t, m.ask("POST", "runs/"+with+"/1.2/keys", nil, &got))
	require.Equal(t, map[string]any{"values": map[string]any{"other": "another-word"}}, got, "and not the other key")
	c.goOnFrom(parent, domain.Queued, 9, domain.Interrupted)
	require.Equal(t, "keys_ended", m.ask("POST", "runs/"+with+"/1.2/keys", nil, nil))
}
