package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/signed"
)

// seal signs as the key service lets the service follow sign.
type seal struct {
	private *ecdsa.PrivateKey
	public  signed.JWK
	kid     string
	signed  int
}

func newSeal(t *testing.T) *seal {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	public, err := signed.NewJWK(&key.PublicKey)
	require.NoError(t, err)
	kid, err := signed.Thumbprint(&key.PublicKey)
	require.NoError(t, err)
	return &seal{private: key, public: public, kid: kid}
}

func (s *seal) Key(context.Context) (signed.JWK, error) { return s.public, nil }

func (s *seal) Sign(_ context.Context, typ string, body []byte) ([]byte, error) {
	s.signed++
	return signed.SealRecord(typ, signed.Record{Issuer: members.Issuer("tnt_a"), Tenant: "tnt_a", Body: body}, s.private, s.kid)
}

// listing is an installation whose list is signed, with stand-in members.
type listing struct {
	*clusters
	by     *seal
	trust  members.Trust
	notary *members.Notary
}

func openListing(t *testing.T) *listing {
	t.Helper()
	l := &listing{clusters: openClusters(t), by: newSeal(t)}
	l.trust = l.handlers.Members.Trust
	l.trust.ListKey = l.by.kid
	l.list = l.trust.Start()
	l.handlers.ListWait = time.Millisecond
	l.restart()
	return l
}

// restart is a start of both services.
func (l *listing) restart() {
	l.handlers.Members = &members.Directory{Trust: l.trust, From: l.store}
	l.notary = &members.Notary{Directory: &members.Directory{Trust: l.trust, From: l.store}, Office: store.Office{Store: l.store}, Signer: l.by, Clock: l.clock}
}

// later lets time go by. The administrator signs in again.
func (l *listing) later(d time.Duration) {
	l.clock.Add(d)
	l.me = l.issuer.Token(l.t, map[string]any{"role": "admin", "sub": "usr_00000000000000000000000000"})
}

func (l *listing) pass() error { return l.notary.Pass(l.t.Context()) }

// peer is a member as another one sees it: it holds the list and has a key of its own.
type peer struct {
	*controller
	entry   members.Entry
	private ed25519.PrivateKey
	held    members.Held
}

func (l *listing) peer(vote bool) *peer {
	l.t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(l.t, err)
	word := l.word()
	pin := []string{strings.Repeat("c", 44)}
	key := base64.StdEncoding.EncodeToString(public)
	b, err := json.Marshal(map[string]any{"protocol": 1, "word": word, "public_key": key, "core_keys": pin, "version": "0.1.0",
		"signature": members.SignJoin(private, word, "", "0.1.0", pin)})
	require.NoError(l.t, err)
	status, out := l.call("", "POST", joinPath, "", string(b))
	require.Equal(l.t, 201, status, out)
	e := members.Entry{ID: out["id"].(string), State: members.Active, PublicKey: key, CorePin: pin, Vote: vote}
	l.change(e.ID, members.Change{Members: []members.Entry{e}})
	return &peer{controller: &controller{c: l.clusters, id: e.ID, key: out["key"].(string)}, entry: e, private: private, held: members.Held{List: l.trust.Start()}}
}

// fetch asks for a newer list, and takes it. It gives whether there was one.
func (p *peer) fetch(now time.Time) (bool, error) {
	p.c.t.Helper()
	var in members.Listed
	code := p.ask("GET", fmt.Sprintf("list?after=%d&changes=%d", p.held.Sheet.Version, p.held.List.Version), nil, &in)
	require.Empty(p.c.t, code)
	if string(in.List) == "null" || in.List == nil {
		return false, nil
	}
	h, err := p.held.Take(p.c.t.Context(), in, now)
	p.held = h
	return true, err
}

func (l *listing) newer(p *peer) {
	l.t.Helper()
	there, err := p.fetch(l.clock.Now())
	require.NoError(l.t, err)
	require.True(l.t, there)
}

type tokenAnswer struct {
	Token json.RawMessage `json:"token"`
	Key   signed.JWK      `json:"key"`
}

func (p *peer) token() (tokenAnswer, string) {
	p.c.t.Helper()
	var out tokenAnswer
	code := p.ask("GET", "token", nil, &out)
	return out, code
}

func TestMemberList_SignedWhenItIsDue(t *testing.T) {
	l := openListing(t)
	require.NoError(t, l.pass())
	p := l.peer(true)
	there, err := p.fetch(l.clock.Now())
	require.NoError(t, err)
	require.True(t, there, "the empty list")
	require.Empty(t, p.held.List.Members)
	require.NoError(t, l.pass())
	l.newer(p)
	require.Equal(t, l.list, p.held.List)
	there, _ = p.fetch(l.clock.Now())
	require.False(t, there)

	n := l.by.signed
	require.NoError(t, l.pass())
	require.Equal(t, n, l.by.signed, "nothing is due")
	l.later(time.Hour)
	require.NoError(t, l.pass())
	require.Equal(t, n+2, l.by.signed, "the list and the token, each hour")
	l.newer(p)
	l.restart()
	require.NoError(t, l.pass())
	require.Equal(t, n+2, l.by.signed, "a new copy signs nothing that is there")

	e := p.entry
	e.State = members.Draining
	l.change(e.ID, members.Change{Members: []members.Entry{e}, Patience: 3600})
	require.NoError(t, l.pass())
	l.newer(p)
	require.Equal(t, members.Draining, p.held.List.Members[e.ID].State)
	require.EqualValues(t, 3600, p.held.List.Patience)
}

// A caller that waits gets the list in the moment in which it is there.
func TestMemberList_Waits(t *testing.T) {
	l := openListing(t)
	p := l.peer(true)
	l.handlers.ListWait = time.Minute
	done := make(chan error, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		done <- l.pass()
	}()
	l.newer(p)
	require.NoError(t, <-done)
}

// What an administrator did not sign never reaches a signed list, whoever wrote it into the database.
func TestMemberList_OnlyWhatAnAdministratorSigned(t *testing.T) {
	l := openListing(t)
	p := l.peer(false)
	require.NoError(t, l.pass())
	l.newer(p)
	before := p.held
	l.write("UPDATE gleipnir_members SET vote = 1")
	l.later(2 * time.Hour)
	require.NoError(t, l.pass())
	l.newer(p)
	require.False(t, p.held.List.Members[p.id].Vote)
	require.Equal(t, before.List, p.held.List)

	_, stranger, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	e := p.entry
	e.Vote = true
	s, err := members.Sign(members.Change{Installation: "tnt_a", Version: 2, Round: 1, Members: []members.Entry{e}}, stranger)
	require.NoError(t, err)
	l.write("INSERT INTO gleipnir_member_changes (tenant_id, version, change, key, signature, made_by, created_at) VALUES (?, 2, ?, ?, ?, 'x', 0)",
		l.store.Tenant, s.Change, l.trust.Administrators[0], s.Signature)
	n := l.by.signed
	l.later(2 * time.Hour)
	require.ErrorIs(t, l.pass(), members.ErrSignature)
	require.Equal(t, n, l.by.signed)
}

func TestMemberKey(t *testing.T) {
	l := openListing(t)
	a := l.peer(true)
	require.NoError(t, l.pass())
	other := &peer{controller: a.controller, held: members.Held{List: l.trust.Start()}}
	l.newer(other)
	old, code := a.token()
	require.Empty(t, code)
	speaks := func(x tokenAnswer, key string) error {
		_, err := other.held.Speaks(t.Context(), x.Token, x.Key, key, l.clock.Now())
		return err
	}
	require.NoError(t, speaks(old, a.entry.PublicKey))

	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	fresh := base64.StdEncoding.EncodeToString(public)
	asks := func(key, signature string) string {
		return a.ask("POST", "key", map[string]any{"public_key": key, "signature": signature}, nil)
	}
	require.Equal(t, "key_not_signed", asks(fresh, members.SignKey(private, "tnt_a", a.id, fresh)))
	require.Equal(t, "invalid_request", asks("a", ""))
	require.Equal(t, "invalid_request", asks(a.entry.PublicKey, members.SignKey(a.private, "tnt_a", a.id, a.entry.PublicKey)))
	signature := members.SignKey(a.private, "tnt_a", a.id, fresh)
	require.Empty(t, asks(fresh, signature))
	require.NoError(t, l.pass())
	there, _ := other.fetch(l.clock.Now())
	require.False(t, there, "the member alone changes nothing")
	_, out := l.call(l.me, "GET", membersPath, "", "")
	row := out["members"].([]any)[0].(map[string]any)
	require.Equal(t, []any{fresh, signature}, []any{row["next_key"], row["next_key_signature"]})

	e := a.entry
	e.PublicKey = fresh
	status, out := l.call(l.me, "PATCH", membersPath+"/"+a.id, "", l.signed(members.Change{Members: []members.Entry{e}}))
	require.Equal(t, 400, status, "the administrator alone neither")
	require.Equal(t, "old_key_signature", out["error"].(map[string]any)["details"].(map[string]any)["rule"])
	e.KeySignature = signature
	l.change(a.id, members.Change{Members: []members.Entry{e}})
	_, out = l.call(l.me, "GET", membersPath, "", "")
	row = out["members"].([]any)[0].(map[string]any)
	require.Equal(t, []any{fresh, nil, nil}, []any{row["public_key"], row["next_key"], row["next_key_signature"]})

	// From the change until everybody knows it, no call fails: the member shows the old key until it has the new token.
	_, code = a.token()
	require.Equal(t, "list_not_signed", code, "none for the new key yet")
	require.NoError(t, speaks(old, a.entry.PublicKey))
	require.NoError(t, l.pass())
	next, code := a.token()
	require.Empty(t, code)
	require.NoError(t, speaks(old, a.entry.PublicKey))
	l.newer(other)
	require.NoError(t, speaks(old, a.entry.PublicKey))
	require.NoError(t, speaks(next, fresh))

	e.KeySignature, e.State, e.Vote = "", members.Gone, false
	l.change(a.id, members.Change{Members: []members.Entry{e}})
	_, code = a.token()
	require.Equal(t, "member_not_confirmed", code)
	require.NoError(t, speaks(next, fresh), "until the list comes")
	require.NoError(t, l.pass())
	left, err := store.Office{Store: l.store}.Tokens(t.Context())
	require.NoError(t, err)
	require.Empty(t, left)
}

func TestMemberList_AfterABackup(t *testing.T) {
	l := openListing(t)
	p := l.peer(true)
	require.NoError(t, l.pass())
	l.newer(p)
	putBack := l.backup()
	for range 3 {
		l.later(time.Hour)
		require.NoError(t, l.pass())
		l.newer(p)
	}
	require.EqualValues(t, 4, p.held.Sheet.Version)
	putBack()
	l.restart()
	there, _ := p.fetch(l.clock.Now())
	require.False(t, there)
	n := l.by.signed
	require.ErrorIs(t, l.pass(), members.ErrNotLooked)
	// Another change is no look.
	l.change("", members.Change{Patience: 3600})
	require.ErrorIs(t, l.pass(), members.ErrNotLooked)
	require.Equal(t, n, l.by.signed)
	l.change("", members.Change{Looked: true})
	require.NoError(t, l.pass())
	l.newer(p)
	require.EqualValues(t, 5, p.held.Sheet.Version)

	// One that knows later changes than are here stops the list, until it is gone.
	l.write("UPDATE gleipnir_members SET list_version = 99")
	l.later(time.Hour)
	require.ErrorIs(t, l.pass(), members.ErrBehind)
	e := p.entry
	e.State, e.Vote = members.Gone, false
	l.change(p.id, members.Change{Members: []members.Entry{e}})
	require.NoError(t, l.pass())
}

func TestMemberList_Refused(t *testing.T) {
	l := openListing(t)
	p := l.peer(true)
	for _, path := range []string{"list?after=-1", "list?after=x", "list?changes=-1", "list?after=1000001"} {
		require.Equal(t, "invalid_request", p.ask("GET", path, nil, nil), path)
	}
	_, code := p.token()
	require.Equal(t, "list_not_signed", code)
	stranger := &controller{c: l.clusters, key: members.NewKey()}
	for _, path := range []string{"list", "token"} {
		require.Equal(t, "member_unknown", stranger.ask("GET", path, nil, nil))
	}

	// A key that no administrator named signs nothing.
	right := l.by
	l.by = newSeal(t)
	l.restart()
	require.ErrorIs(t, l.pass(), members.ErrOtherKey)
	require.Zero(t, l.by.signed)
	l.change("", members.Change{ListKey: l.by.kid})
	require.NoError(t, l.pass())
	l.newer(p)
	l.by = right
	l.restart()
	require.ErrorIs(t, l.pass(), members.ErrOtherKey, "the key before")
}

func TestMembers_ShowsTheKeyOfTheList(t *testing.T) {
	l := openListing(t)
	_, out := l.call(l.me, "GET", membersPath, "", "")
	require.Nil(t, out["list_key"])
	key, err := json.Marshal(l.by.public)
	require.NoError(t, err)
	l.write("INSERT INTO gleipnir_signing_key (id, epoch, kid, public_jwk, sealed_private, state, made_at) VALUES ('glk_a', 1, ?, ?, '', 'live', 0)", l.by.kid, string(key))
	_, out = l.call(l.me, "GET", membersPath, "", "")
	require.Equal(t, l.by.kid, out["list_key"])
}
