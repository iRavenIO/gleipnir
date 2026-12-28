package api

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

const (
	membersPath = "/gleipnir/v1/members"
	joinPath    = "/gleipnir/member/v1/join"
	callPath    = "/gleipnir/member/v1/call"
)

// clusters is a bench with the keys of an administrator.
type clusters struct {
	*bench
	key  ed25519.PrivateKey
	me   string
	list members.List
}

func openClusters(t *testing.T) *clusters {
	t.Helper()
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	b := open(t)
	trust := members.Trust{Installation: "tnt_a", ListKey: strings.Repeat("l", 43), Administrators: []string{base64.StdEncoding.EncodeToString(public)}}
	b.handlers.Members = &members.Directory{Trust: trust, From: b.store}
	return &clusters{bench: b, key: key, me: b.issuer.Token(t, map[string]any{"role": "admin", "sub": ids.New("usr")}), list: trust.Start()}
}

func (c *clusters) word() string {
	c.t.Helper()
	status, out := c.call(c.me, "POST", membersPath+"/words", "", "")
	require.Equal(c.t, 201, status, out)
	return out["word"].(string)
}

func joining(t *testing.T, word string) string {
	t.Helper()
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	pin := []string{strings.Repeat("d", 44), strings.Repeat("c", 44)}
	b, err := json.Marshal(map[string]any{"protocol": 1, "word": word, "public_key": base64.StdEncoding.EncodeToString(public),
		"core_keys": pin, "address": "a.example.com:8443", "version": "0.1.0",
		"signature": members.SignJoin(key, word, "a.example.com:8443", "0.1.0", pin)})
	require.NoError(t, err)
	return string(b)
}

// join makes a pending member, and gives its entry as an administrator would sign it, and its key.
func (c *clusters) join() (members.Entry, string) {
	c.t.Helper()
	body := joining(c.t, c.word())
	status, out := c.call("", "POST", joinPath, "", body)
	require.Equal(c.t, 201, status, out)
	var in struct {
		PublicKey string   `json:"public_key"`
		CoreKeys  []string `json:"core_keys"`
	}
	require.NoError(c.t, json.Unmarshal([]byte(body), &in))
	require.Equal(c.t, c.handlers.Members.Trust.Fingerprint(in.PublicKey, in.CoreKeys), out["fingerprint"])
	return members.Entry{ID: out["id"].(string), State: members.Active, PublicKey: in.PublicKey, CorePin: members.Pin(in.CoreKeys),
		Address: "a.example.com:8443", Vote: true}, out["key"].(string)
}

func (c *clusters) signed(change members.Change) string {
	c.t.Helper()
	change.Installation, change.Version = "tnt_a", c.list.Version+1
	change.Round, _ = c.list.RoundAfter(change)
	s, err := members.Sign(change, c.key)
	require.NoError(c.t, err)
	b, err := json.Marshal(s)
	require.NoError(c.t, err)
	return string(b)
}

// change sends a signed change that is taken.
func (c *clusters) change(id string, change members.Change) string {
	c.t.Helper()
	body := c.signed(change)
	path := membersPath
	if id != "" {
		path += "/" + id
	}
	status, out := c.call(c.me, "PATCH", path, "", body)
	require.Equal(c.t, 200, status, out)
	var s members.Signed
	require.NoError(c.t, json.Unmarshal([]byte(body), &s))
	next, err := c.list.Next(s)
	require.NoError(c.t, err)
	c.list = next
	require.EqualValues(c.t, next.Round, out["round"])
	return body
}

// asMember calls as a controller, and gives the status, the code of an error, and the answer.
func (c *clusters) asMember(key, body string) (int, string, map[string]any) {
	c.t.Helper()
	r, err := http.NewRequestWithContext(c.t.Context(), "POST", c.url+callPath, strings.NewReader(body))
	require.NoError(c.t, err)
	if key != "" {
		r.Header.Set("Gleipnir-Member-Key", key)
	}
	res, err := http.DefaultClient.Do(r)
	require.NoError(c.t, err)
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	require.NoError(c.t, err)
	apitest.Answer(c.t, "POST", callPath, res.StatusCode, raw)
	var out map[string]any
	require.NoError(c.t, json.Unmarshal(raw, &out))
	e, _ := out["error"].(map[string]any)
	code, _ := e["code"].(string)
	return res.StatusCode, code, out
}

const since0 = `{"protocol":1,"members":0}`

func (c *clusters) memberRefused(want string, status int, key string) {
	c.t.Helper()
	got, code, _ := c.asMember(key, since0)
	require.Equal(c.t, want, code)
	require.Equal(c.t, status, got)
}

func TestMembers_JoinConfirmReplace(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	one, oneKey := c.join()
	c.memberRefused("member_not_confirmed", 403, oneKey)
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	status, _, out := c.asMember(oneKey, since0)
	require.Equal(t, 200, status)
	require.Equal(t, 1.0, out["round"])
	require.Equal(t, "active", out["state"])

	// The member replays what it got from the word alone, and comes to the same list.
	var got struct{ Changes []members.Signed }
	raw, err := json.Marshal(out)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &got))
	list, err := c.handlers.Members.Trust.Replay(got.Changes)
	require.NoError(t, err)
	require.Equal(t, one.ID, list.Voter)
	_, _, out = c.asMember(oneKey, `{"protocol":1,"members":1}`)
	require.Empty(t, out["changes"])

	// A second one may join and wait, and is not taken in beside the first.
	two, twoKey := c.join()
	c.refused("one_member_only", 409, c.me, "PATCH", membersPath+"/"+two.ID, "", c.signed(members.Change{Members: []members.Entry{two}}))
	c.memberRefused("member_not_confirmed", 403, twoKey)

	left := one
	left.State, left.Vote = members.Gone, false
	c.change(two.ID, members.Change{Members: []members.Entry{left, two}, OldIsDestroyed: true})
	c.memberRefused("member_not_confirmed", 403, oneKey)
	_, _, out = c.asMember(twoKey, since0)
	require.Equal(t, 2.0, out["round"])
	require.Len(t, out["changes"], 2)

	// The old one gone first, and the new one confirmed after.
	left = two
	left.State, left.Vote = members.Gone, false
	c.change(two.ID, members.Change{Members: []members.Entry{left}})
	c.memberRefused("member_not_confirmed", 403, twoKey)
	three, threeKey := c.join()
	c.change(three.ID, members.Change{Members: []members.Entry{three}})
	_, _, out = c.asMember(threeKey, since0)
	require.Equal(t, 3.0, out["round"])
	c.change(three.ID, members.Change{NewRound: true})
	three.State = members.Draining
	c.change(three.ID, members.Change{Members: []members.Entry{three}})
	_, _, out = c.asMember(threeKey, since0)
	require.Equal(t, 4.0, out["round"])
	require.Equal(t, "draining", out["state"])

	_, out = c.call(c.me, "GET", membersPath, "", "")
	require.Equal(t, 4.0, out["round"])
	require.Len(t, out["changes"], 6)
	var states []string
	for _, m := range out["members"].([]any) {
		states = append(states, m.(map[string]any)["state"].(string))
	}
	require.Equal(t, []string{"gone", "gone", "draining"}, states)
	n, err := store.Unsigned(t.Context(), c.store, c.handlers.Members)
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestMembers_AChangeIsTakenOnceAndOnlySigned(t *testing.T) {
	c := openClusters(t)
	one, oneKey := c.join()
	good := c.signed(members.Change{Members: []members.Entry{one}})
	at := membersPath + "/" + one.ID
	c.refused("forbidden", 403, c.issuer.Token(t, nil), "PATCH", at, "", good)
	c.refused("missing_credentials", 401, "", "PATCH", at, "", good)
	c.refused("invalid_request", 400, c.me, "PATCH", membersPath+"/"+ids.New("mem"), "", good)

	key := c.key
	_, other, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	c.key = other
	c.refused("change_not_signed", 403, c.me, "PATCH", at, "", c.signed(members.Change{Members: []members.Entry{one}}))
	c.key = key
	c.refused("change_not_signed", 403, c.me, "PATCH", at, "", strings.Replace(good, "a.example.com", "b.example.com", 1))
	strange := one
	strange.ID = ids.New("mem")
	e := c.refused("change_refused", 400, c.me, "PATCH", membersPath+"/"+strange.ID, "", c.signed(members.Change{Members: []members.Entry{strange}}))
	require.Equal(t, map[string]any{"rule": "not_joined"}, e["details"])
	c.memberRefused("member_not_confirmed", 403, oneKey)

	sent := c.change(one.ID, members.Change{Members: []members.Entry{one}})
	c.refused("change_too_late", 409, c.me, "PATCH", at, "", sent)
	left := one
	left.State, left.Vote = members.Gone, false
	c.change(one.ID, members.Change{Members: []members.Entry{left}})
	c.refused("change_too_late", 409, c.me, "PATCH", at, "", sent)
	e = c.refused("change_refused", 400, c.me, "PATCH", at, "", c.signed(members.Change{Members: []members.Entry{one}}))
	require.Equal(t, map[string]any{"rule": "member_gone"}, e["details"])
}

// Whoever has the credential of the API can write every row, and still makes no member of it.
func TestMembers_RowsAloneConfirmNobody(t *testing.T) {
	c := openClusters(t)
	one, oneKey := c.join()
	write := func(text string, args ...any) {
		t.Helper()
		_, err := c.store.DB.Exec(t.Context(), rq.Stmt{SQL: text, Args: args})
		require.NoError(t, err)
	}
	write("UPDATE gleipnir_members SET state = 'active', vote = 1 WHERE id = ?", one.ID)
	c.memberRefused("member_not_confirmed", 403, oneKey)
	n, err := store.Unsigned(t.Context(), c.store, c.handlers.Members)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	_, forger, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	c.key = forger
	var s members.Signed
	require.NoError(t, json.Unmarshal([]byte(c.signed(members.Change{Members: []members.Entry{one}})), &s))
	write("INSERT INTO gleipnir_member_changes (tenant_id, version, change, key, signature, made_by, created_at) VALUES (?, 1, ?, ?, ?, '', 1)",
		c.store.Tenant, s.Change, s.Key, s.Signature)
	status, _, _ := c.asMember(oneKey, since0)
	require.Equal(t, 500, status)
	_, err = store.Unsigned(t.Context(), c.store, c.handlers.Members)
	require.ErrorIs(t, err, members.ErrSignature)
}

func TestMembers_Words(t *testing.T) {
	c := openClusters(t)
	word := c.word()
	c.refused("forbidden", 403, c.issuer.Token(t, nil), "POST", membersPath+"/words", "", "")
	body := joining(t, word)
	for field, change := range map[string][2]string{
		"public_key": {`"public_key":"`, `"public_key":"!`}, "address": {"a.example.com:8443", "a.example.com"},
		"version": {"0.1.0", "0 1"}, "core_keys": {`["d`, `["","d`}, "protocol": {`"protocol":1`, `"protocol":2`},
	} {
		e := c.refused("invalid_request", 400, "", "POST", joinPath, "", strings.Replace(body, change[0], change[1], 1))
		require.Equal(t, map[string]any{"field": field}, e["details"])
	}
	// Another address, or the public keys of another cluster, do not go through.
	e := c.refused("invalid_request", 400, "", "POST", joinPath, "", strings.Replace(body, "a.example.com", "b.example.com", 1))
	require.Equal(t, map[string]any{"field": "signature"}, e["details"])
	e = c.refused("protocol_too_old", 426, "", "POST", joinPath, "", strings.Replace(body, `"protocol":1`, `"protocol":0`, 1))
	require.Equal(t, map[string]any{"protocol": 1.0}, e["details"])
	c.refused("word_refused", 403, "", "POST", joinPath, "", joining(t, "a"))
	forged, _, err := c.handlers.Members.Trust.NewWord()
	require.NoError(t, err)
	c.refused("word_refused", 403, "", "POST", joinPath, "", joining(t, forged))

	status, _ := c.call("", "POST", joinPath, "", body)
	require.Equal(t, 201, status)
	c.refused("word_refused", 403, "", "POST", joinPath, "", joining(t, word))
	word = c.word()
	c.clock.Add(time.Hour)
	c.refused("word_refused", 403, "", "POST", joinPath, "", joining(t, word))
	c.memberRefused("member_unknown", 401, "")
	c.memberRefused("member_unknown", 401, "gmk_a")

	// Neither the word nor the key of the member is in a table.
	rows, err := c.store.DB.Query(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT hash FROM gleipnir_member_words UNION ALL SELECT key_hash FROM gleipnir_members"})
	require.NoError(t, err)
	for rows.Next() {
		var hash string
		require.NoError(t, rows.Scan(&hash))
		require.Regexp(t, "^[0-9a-f]{64}$", hash)
	}
}

// Only a signed change makes a cluster a place, whatever a row says.
func TestMembers_AClusterIsAPlaceOnceItIsConfirmed(t *testing.T) {
	c := openClusters(t)
	one, _ := c.join()
	c.write("UPDATE gleipnir_members SET state = 'active', vote = 1 WHERE id = ?", one.ID)
	c.refused("no_place", 503, c.me, "POST", runs, "a", hi)
	named := strings.Replace(hi, "{", `{"place":"`+one.ID+`",`, 1)
	c.refused("invalid_request", 400, c.me, "POST", runs, "a", named)
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	for key, body := range map[string]string{"a": hi, "b": named} {
		status, out := c.call(c.me, "POST", runs, key, body)
		require.Equal(t, 201, status)
		require.Equal(t, one.ID, out["place"])
	}
	one.State = members.Draining
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	c.refused("no_place", 503, c.me, "POST", runs, "c", hi)

	// A place of a program built for tests comes first, though the cluster is older.
	c.clock.Add(time.Second)
	c.place()
	_, out := c.call(c.me, "POST", runs, "c", hi)
	require.NotEqual(t, one.ID, out["place"])
}

func TestMembers_NotSetUp(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	b.refused("members_not_set_up", 503, me, "POST", membersPath+"/words", "", "")
	b.refused("members_not_set_up", 503, "", "POST", joinPath, "", "{}")
	status, out := b.call(me, "GET", membersPath, "", "")
	require.Equal(t, 200, status)
	require.Len(t, out["members"], 1)
	require.Empty(t, out["changes"])
}
