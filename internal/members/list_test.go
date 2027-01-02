package members

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/signed"
)

var noon = time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

// signer is the key of an installation.
type signer struct {
	t       *testing.T
	private *ecdsa.PrivateKey
	public  signed.JWK
	kid     string
}

func newSigner(t *testing.T) *signer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	public, err := signed.NewJWK(&key.PublicKey)
	require.NoError(t, err)
	kid, err := signed.Thumbprint(&key.PublicKey)
	require.NoError(t, err)
	return &signer{t, key, public, kid}
}

func (s *signer) seal(typ string, body any) []byte {
	s.t.Helper()
	b, err := json.Marshal(body)
	require.NoError(s.t, err)
	out, err := signed.SealRecord(typ, signed.Record{Issuer: Issuer("tnt_a"), Tenant: "tnt_a", Body: b}, s.private, s.kid)
	require.NoError(s.t, err)
	return out
}

// sheets is a world whose list is signed, with stand-in members that hold it.
type sheets struct {
	*world
	by      *signer
	version int64
}

func openSigning(t *testing.T) *sheets {
	t.Helper()
	w := &sheets{world: open(t), by: newSigner(t)}
	w.trust.ListKey = w.by.kid
	w.list = w.trust.Start()
	return w
}

func (w *sheets) sheet() Sheet {
	w.version++
	return Sheet{Version: w.version, Changes: w.list.Version, Digest: w.list.Digest, From: noon.Unix(), Until: noon.Add(ListHolds).Unix()}
}

func (w *sheets) listed(after int64, s Sheet) Listed {
	return Listed{List: w.by.seal(ListType, s), Key: w.by.public, Changes: w.all[after:]}
}

func (w *sheets) member() Held { return Held{List: w.trust.Start()} }

func (w *sheets) taken(h Held) Held {
	w.t.Helper()
	h, err := h.Take(w.t.Context(), w.listed(h.List.Version, w.sheet()), noon)
	require.NoError(w.t, err)
	return h
}

// rekey gives a member a new key, signed with the old one.
func (w *sheets) rekey(e Entry, old ed25519.PrivateKey) (Entry, ed25519.PrivateKey) {
	w.t.Helper()
	public, key := pair(w.t)
	e.PublicKey, e.KeySignature = public, SignKey(old, w.trust.Installation, e.ID, public)
	w.take(Change{Members: []Entry{e}})
	e.KeySignature = ""
	require.Equal(w.t, e, w.list.Members[e.ID], "the signature is not kept in the entry")
	return e, key
}

func (w *sheets) known(vote bool) (Entry, ed25519.PrivateKey) {
	w.t.Helper()
	e := w.entry(Active, vote)
	public, key := pair(w.t)
	e.PublicKey = public
	w.take(Change{Members: []Entry{e}})
	return e, key
}

func TestTake_RefusesByName(t *testing.T) {
	w := openSigning(t)
	a, _ := w.known(true)
	h := w.taken(w.member())
	a.State = Draining
	w.take(Change{Members: []Entry{a}})
	good := w.sheet()
	stranger := newSigner(t)
	for name, c := range map[string]struct {
		want error
		f    func(*Sheet) Listed
	}{
		"another key": {ErrListKey, func(s *Sheet) Listed { return Listed{stranger.seal(ListType, s), stranger.public, w.all[1:]} }},
		"a list that was cut": {ErrListForm, func(s *Sheet) Listed {
			l := w.listed(1, *s)
			l.List = append([]byte{}, l.List[:len(l.List)-2]...)
			return l
		}},
		"the right thumbprint over a wrong signature": {ErrListKey, func(s *Sheet) Listed {
			other := *s
			other.Version++
			var l, from map[string]any
			require.NoError(t, json.Unmarshal(w.by.seal(ListType, s), &l))
			require.NoError(t, json.Unmarshal(w.by.seal(ListType, other), &from))
			l["payload"] = from["payload"]
			forged, err := json.Marshal(l)
			require.NoError(t, err)
			return Listed{forged, w.by.public, w.all[1:]}
		}},
		"a token":              {ErrListForm, func(s *Sheet) Listed { return Listed{w.by.seal(TokenType, s), w.by.public, w.all[1:]} }},
		"the same version":     {ErrListOlder, func(s *Sheet) Listed { s.Version = h.Sheet.Version; return w.listed(1, *s) }},
		"a change is left out": {ErrListChanges, func(s *Sheet) Listed { l := w.listed(1, *s); l.Changes = nil; return l }},
		"other changes":        {ErrListChanges, func(s *Sheet) Listed { s.Digest = Hash("other"); return w.listed(1, *s) }},
		"too old":              {ErrListEnded, func(s *Sheet) Listed { s.Until = noon.Unix(); return w.listed(1, *s) }},
		"from the future":      {ErrListEnded, func(s *Sheet) Listed { s.From = noon.Add(2 * time.Minute).Unix(); return w.listed(1, *s) }},
		"no administrator": {ErrSignature, func(s *Sheet) Listed {
			l := w.listed(1, *s)
			l.Changes = []Signed{{Change: l.Changes[0].Change, Key: l.Changes[0].Key, Signature: l.Changes[0].Signature[1:]}}
			return l
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := good
			got, err := h.Take(t.Context(), c.f(&s), noon)
			require.ErrorIs(t, err, c.want)
			require.Equal(t, h, got, "what is held stays")
		})
	}
	h, err := h.Take(t.Context(), w.listed(1, good), noon)
	require.NoError(t, err)
	require.Equal(t, Draining, h.List.Members[a.ID].State)
}

func TestTake_TheKeyOfTheListChangesOnlyByAnAdministrator(t *testing.T) {
	w := openSigning(t)
	w.known(true)
	h := w.taken(w.member())
	w.by = newSigner(t)
	_, err := h.Take(t.Context(), w.listed(1, w.sheet()), noon)
	require.ErrorIs(t, err, ErrListKey)
	w.refused(Rule("list_key"), w.sign(Change{ListKey: "short"}, nil))
	w.take(Change{ListKey: w.by.kid})
	h = w.taken(h)
	require.Equal(t, w.by.kid, h.List.ListKey)
	require.Equal(t, h.List, w.taken(w.member()).List, "one that joins later learns it from the changes")
}

func TestKeyOfAMember(t *testing.T) {
	w := openSigning(t)
	a, first := w.known(true)
	late := w.taken(w.member())
	stranger, strange := pair(t)
	forged := a
	forged.PublicKey = stranger
	for name, signature := range map[string]string{
		"no signature":         "",
		"its own signature":    SignKey(strange, "tnt_a", a.ID, stranger),
		"for another member":   SignKey(first, "tnt_a", "mem_b", stranger),
		"for another key":      SignKey(first, "tnt_a", a.ID, a.PublicKey),
		"another installation": SignKey(first, "tnt_b", a.ID, stranger),
	} {
		t.Run(name, func(t *testing.T) {
			e := forged
			e.KeySignature = signature
			s := w.sign(Change{Members: []Entry{e}}, nil)
			w.refused(Rule("old_key_signature"), s)
			_, err := late.Take(t.Context(), Listed{List: w.by.seal(ListType, w.sheet()), Key: w.by.public, Changes: []Signed{s}}, noon)
			require.ErrorIs(t, err, Rule("old_key_signature"), "a member refuses it too")
		})
	}
	same := a
	same.KeySignature = SignKey(first, "tnt_a", a.ID, a.PublicKey)
	w.refused(Rule("old_key_signature"), w.sign(Change{Members: []Entry{same}}, nil))

	second, key := w.rekey(a, first)
	again := second
	again.PublicKey, again.KeySignature = a.PublicKey, SignKey(key, "tnt_a", a.ID, a.PublicKey)
	w.refused(Rule("key_used"), w.sign(Change{Members: []Entry{again}}, nil))
	third, _ := w.rekey(second, key)

	late = w.taken(late)
	require.Equal(t, third.PublicKey, late.List.Members[a.ID].PublicKey, "it missed one change")
	require.False(t, late.Changed(a.ID, second.PublicKey, third.PublicKey))
	require.True(t, late.Changed(a.ID, a.PublicKey), "a member whose key somebody else changed")
	require.False(t, late.Changed("mem_b", a.PublicKey))
}

func TestAMemberThatIsGoneDoesNotComeBack(t *testing.T) {
	w := openSigning(t)
	a, key := w.known(true)
	h := w.taken(w.member())
	w.take(Change{Members: []Entry{gone(a)}})
	h = w.taken(h)
	public, _ := pair(t)
	back := a
	back.PublicKey, back.KeySignature = public, SignKey(key, "tnt_a", a.ID, public)
	s := w.sign(Change{Members: []Entry{back}}, nil)
	_, err := h.Take(t.Context(), Listed{List: w.by.seal(ListType, w.sheet()), Key: w.by.public, Changes: []Signed{s}}, noon)
	require.ErrorIs(t, err, Rule("member_gone"))
	other := w.entry(Active, true)
	other.PublicKey = a.PublicKey
	w.refused(Rule("key_used"), w.sign(Change{Members: []Entry{other}}, nil))
}

func TestVotes_AreOdd(t *testing.T) {
	w := openSigning(t)
	w.refused(Rule("even_votes"), w.sign(Change{Members: []Entry{w.entry(Active, true), w.entry(Active, true)}}, nil))
	w.refused(ErrSecond, w.sign(Change{Members: []Entry{w.entry(Active, true), w.entry(Active, true), w.entry(Active, true)}}, nil))
}

func TestPatienceAndALook(t *testing.T) {
	w := openSigning(t)
	for _, p := range []int64{-1, LeastPatience - 1, MostPatience + 1} {
		w.refused(Rule("patience"), w.sign(Change{Patience: p}, nil))
	}
	w.refused(Rule("empty"), w.sign(Change{}, nil))
	w.take(Change{Patience: 3600})
	w.take(Change{Looked: true})
	require.EqualValues(t, 3600, w.list.Patience)
	require.EqualValues(t, 2, w.list.Version)
}

func TestToken(t *testing.T) {
	w := openSigning(t)
	a, first := w.known(true)
	h := w.taken(w.member())
	token := w.by.seal(TokenType, NewToken(a, noon))
	speaks := func(h Held, token []byte, publicKey string, now time.Time) error {
		_, err := h.Speaks(t.Context(), token, w.by.public, publicKey, now)
		return err
	}
	require.NoError(t, speaks(h, token, a.PublicKey, noon))
	require.NoError(t, speaks(h, token, a.PublicKey, noon.Add(TokenHolds-time.Second)))
	require.ErrorIs(t, speaks(h, token, a.PublicKey, noon.Add(TokenHolds)), ErrToken)
	stranger, _ := pair(t)
	require.ErrorIs(t, speaks(h, token, stranger, noon), ErrToken)
	require.ErrorIs(t, speaks(h, w.by.seal(ListType, NewToken(a, noon)), a.PublicKey, noon), ErrToken, "a list is no token")
	require.ErrorIs(t, speaks(h, newSigner(t).seal(TokenType, NewToken(a, noon)), a.PublicKey, noon), ErrListKey)
	other := NewToken(a, noon)
	other.Purpose = "anything else"
	require.ErrorIs(t, speaks(h, w.by.seal(TokenType, other), a.PublicKey, noon), ErrToken)

	// The key changes while the two speak. The member shows the old key with the old token, or the new one with the new token.
	b, _ := w.rekey(a, first)
	fresh := w.by.seal(TokenType, NewToken(b, noon))
	require.ErrorIs(t, speaks(h, fresh, b.PublicKey, noon), ErrToken, "the list with the new key has not come")
	require.NoError(t, speaks(h, token, a.PublicKey, noon), "so the old key still counts here")
	h = w.taken(h)
	require.NoError(t, speaks(h, token, a.PublicKey, noon.Add(bothKeys-time.Second)))
	require.NoError(t, speaks(h, fresh, b.PublicKey, noon))
	require.ErrorIs(t, speaks(h, token, a.PublicKey, noon.Add(bothKeys)), ErrToken)
	require.NoError(t, speaks(h, fresh, b.PublicKey, noon.Add(bothKeys)))

	w.take(Change{Members: []Entry{gone(b)}})
	h = w.taken(h)
	require.ErrorIs(t, speaks(h, fresh, b.PublicKey, noon), ErrToken)
	require.ErrorIs(t, speaks(h, token, a.PublicKey, noon), ErrToken)
}
