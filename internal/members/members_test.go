package members

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
)

func pair(t *testing.T) (string, ed25519.PrivateKey) {
	t.Helper()
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(public), key
}

type world struct {
	t     *testing.T
	key   ed25519.PrivateKey
	trust Trust
	list  List
	all   []Signed
}

func open(t *testing.T) *world {
	t.Helper()
	public, key := pair(t)
	w := &world{t: t, key: key, trust: Trust{Installation: "tnt_a", ListKey: strings.Repeat("l", 43), Administrators: []string{public}}}
	require.NoError(t, w.trust.check())
	w.list = w.trust.Start()
	return w
}

func (w *world) entry(state State, vote bool) Entry {
	w.t.Helper()
	public, _ := pair(w.t)
	return Entry{ID: ids.New("mem"), State: state, PublicKey: public, CorePin: []string{strings.Repeat("c", 44)}, Address: "a.example.com:8443", Vote: vote}
}

// sign fills in what a good change names, lets f change it, and signs it.
func (w *world) sign(c Change, f func(*Change)) Signed {
	w.t.Helper()
	c.Installation, c.Version = w.trust.Installation, w.list.Version+1
	c.Round, _ = w.list.RoundAfter(c)
	if f != nil {
		f(&c)
	}
	s, err := Sign(c, w.key)
	require.NoError(w.t, err)
	return s
}

func (w *world) take(c Change) {
	w.t.Helper()
	s := w.sign(c, nil)
	next, err := w.list.Next(s)
	require.NoError(w.t, err)
	w.list = next
	w.all = append(w.all, s)
}

func (w *world) refused(want error, s Signed) {
	w.t.Helper()
	before := w.list
	got, err := w.list.Next(s)
	require.ErrorIs(w.t, err, want)
	require.Equal(w.t, before, got)
}

func gone(e Entry) Entry { e.State, e.Vote = Gone, false; return e }

func TestRound_RisesWithEachNewVoter(t *testing.T) {
	w := open(t)
	a, b, c := w.entry(Active, true), w.entry(Active, true), w.entry(Active, true)
	w.take(Change{Members: []Entry{a}})
	require.EqualValues(t, 1, w.list.Round)
	require.Equal(t, a.ID, w.list.Voter)
	a.State = Draining
	w.take(Change{Members: []Entry{a}})
	require.EqualValues(t, 1, w.list.Round, "the voter is the same")
	w.take(Change{Members: []Entry{gone(a), b}})
	require.EqualValues(t, 2, w.list.Round)
	w.take(Change{Members: []Entry{gone(b)}})
	require.EqualValues(t, 2, w.list.Round)
	w.take(Change{Members: []Entry{c}})
	require.EqualValues(t, 3, w.list.Round, "also when the old one went first")
	w.take(Change{NewRound: true})
	require.EqualValues(t, 4, w.list.Round)
	_, ok := w.list.Confirmed(a.ID)
	require.False(t, ok)
	_, ok = w.list.Confirmed(c.ID)
	require.True(t, ok)

	again, err := w.trust.Replay(w.all)
	require.NoError(t, err)
	require.Equal(t, w.list, again)
	for i := range w.all {
		short := append(append([]Signed{}, w.all[:i]...), w.all[i+1:]...)
		_, err := w.trust.Replay(short)
		if i < len(w.all)-1 {
			require.ErrorIs(t, err, ErrOld, "a change that is left out is seen")
		}
	}
}

func TestNext_Refuses(t *testing.T) {
	w := open(t)
	a := w.entry(Active, true)
	unknown, other := pair(t)
	first := w.sign(Change{Members: []Entry{a}}, nil)

	strange, err := Sign(Change{Installation: "tnt_a", Version: 1, Round: 1, Members: []Entry{a}}, other)
	require.NoError(t, err)
	w.refused(ErrSignature, strange)
	strange.Key = w.trust.Administrators[0]
	w.refused(ErrSignature, strange)
	touched := first
	touched.Change = strings.Replace(first.Change, `"vote":true`, `"vote":false`, 1)
	w.refused(ErrSignature, touched)
	touched = first
	touched.Signature = ""
	w.refused(ErrSignature, touched)
	bare := first
	bare.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(w.key, []byte(first.Change)))
	w.refused(ErrSignature, bare)

	refuse := func(rule Rule, e Entry) {
		t.Helper()
		w.refused(rule, w.sign(Change{Members: []Entry{e}}, nil))
	}
	refuse("vote", Entry{ID: a.ID, State: Gone, PublicKey: a.PublicKey, CorePin: a.CorePin, Vote: true})
	for rule, f := range map[Rule][]func(*Entry){
		"id":         {func(e *Entry) { e.ID = ids.New("run") }},
		"state":      {func(e *Entry) { e.State = Pending }, func(e *Entry) { e.State = "" }},
		"public_key": {func(e *Entry) { e.PublicKey = "a" }, func(e *Entry) { e.PublicKey += "\n" }},
		"core_pin":   {func(e *Entry) { e.CorePin = nil }, func(e *Entry) { e.CorePin = []string{strings.Repeat("b", 20), strings.Repeat("a", 20)} }},
		"address":    {func(e *Entry) { e.Address = "https://a" }, func(e *Entry) { e.Address = "a:0" }, func(e *Entry) { e.Address = "a/b:1" }},
		"tags":       {func(e *Entry) { e.Tags = []string{OwnTags + "level=isolated"} }, func(e *Entry) { e.Tags = []string{"a"} }},
	} {
		for _, change := range f {
			e := a
			change(&e)
			refuse(rule, e)
		}
	}
	for rule, f := range map[error]func(*Change){
		Rule("installation"):   func(c *Change) { c.Installation = "tnt_b" },
		ErrOld:                 func(c *Change) { c.Version = 2 },
		Rule("round"):          func(c *Change) { c.Round = 2 },
		Rule("member_twice"):   func(c *Change) { c.Members = append(c.Members, a) },
		Rule("empty"):          func(c *Change) { c.Members = nil },
		Rule("no_voter"):       func(c *Change) { c.Members, c.NewRound = nil, true },
		Rule("administrators"): func(c *Change) { c.Administrators = []string{} },
	} {
		if errors.Is(rule, Rule("administrators")) {
			// An empty list is left out of the JSON, so that a change cannot take away every key.
			s := w.sign(Change{Members: []Entry{a}}, f)
			require.NotContains(t, s.Change, "administrators")
			continue
		}
		w.refused(rule, w.sign(Change{Members: []Entry{a}}, f))
	}
	more := first
	more.Change = strings.Replace(first.Change, "{", `{"more":1,`, 1)
	more.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(w.key, []byte(signing+more.Change)))
	w.refused(Rule("form"), more)

	w.take(Change{Members: []Entry{a}})
	w.refused(ErrOld, first)
	b := w.entry(Active, false)
	w.refused(ErrSecond, w.sign(Change{Members: []Entry{b}}, nil))
	b.PublicKey = a.PublicKey
	w.refused(Rule("key_used"), w.sign(Change{Members: []Entry{gone(a), b}}, nil))
	changed := a
	changed.PublicKey = unknown
	refuse("old_key_signature", changed)
	changed = a
	changed.CorePin = []string{strings.Repeat("d", 44)}
	refuse("core_pin", changed)
	w.take(Change{Members: []Entry{gone(a)}})
	refuse("member_gone", a)
	b.PublicKey = a.PublicKey
	refuse("key_used", b)
}

func TestAdministrators_OnlyAKnownOneNamesOthers(t *testing.T) {
	w := open(t)
	public, key := pair(t)
	s, err := Sign(Change{Installation: "tnt_a", Version: 1, Administrators: []string{public}}, key)
	require.NoError(t, err)
	w.refused(ErrSignature, s)
	old := w.key
	w.take(Change{Administrators: []string{public}})
	w.refused(ErrSignature, w.sign(Change{Members: []Entry{w.entry(Active, true)}}, nil))
	w.key = key
	w.take(Change{Members: []Entry{w.entry(Active, true)}})
	_, err = w.trust.Replay(w.all)
	require.NoError(t, err)
	w.key = old
	w.refused(Rule("administrators"), func() Signed {
		w.key = key
		return w.sign(Change{Administrators: []string{"a"}}, nil)
	}())
}

func TestWord_CarriesTheTrust(t *testing.T) {
	w := open(t)
	word, hash, err := w.trust.NewWord()
	require.NoError(t, err)
	require.Equal(t, hash, WordHash(word))
	require.NotContains(t, word, hash)
	got, err := ReadWord(word)
	require.NoError(t, err)
	require.Equal(t, w.trust, got)
	for _, bad := range []string{"", "gjw_a", "x." + strings.SplitN(word, ".", 2)[1]} {
		require.Empty(t, WordHash(bad))
	}
	_, err = ReadWord(word[:len(word)-5])
	require.Error(t, err)

	// Whoever changes a word on its way, to be trusted by the cluster, changes the fingerprint.
	public, _ := pair(t)
	pin := []string{strings.Repeat("b", 20), strings.Repeat("a", 20)}
	right := w.trust.Fingerprint(public, pin)
	require.Regexp(t, "^([0-9a-f]{8}-){7}[0-9a-f]{8}$", right)
	require.Equal(t, right, w.trust.Fingerprint(public, []string{pin[1], pin[0]}))
	for _, f := range []func(*Trust){
		func(t *Trust) { t.ListKey = strings.Repeat("m", 43) }, func(t *Trust) { t.Installation = "tnt_b" },
		func(t *Trust) { t.Checkpoint = &Checkpoint{Version: 1, Digest: strings.Repeat("0", 64)} },
		func(t *Trust) { t.Administrators = []string{public} }, func(t *Trust) { t.Administrators = append([]string{public}, t.Administrators...) },
	} {
		forged := w.trust
		f(&forged)
		require.NotEqual(t, right, forged.Fingerprint(public, pin))
	}
	require.NotEqual(t, right, w.trust.Fingerprint(public, pin[:1]))
	require.NotEqual(t, right, w.trust.Fingerprint(w.trust.Administrators[0], pin))
}

func TestReadTrust(t *testing.T) {
	w := open(t)
	good, err := json.Marshal(w.trust)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "trust")
	read := func(text string) error {
		require.NoError(t, os.WriteFile(file, []byte(text), 0o600))
		got, err := ReadTrust(file)
		if err == nil {
			require.Equal(t, w.trust, *got)
		}
		return err
	}
	require.NoError(t, read(string(good)))
	for _, bad := range []string{"", "{}", string(good) + "{}", strings.Replace(string(good), "{", `{"a":1,`, 1),
		`{"installation":"a","list_key":"` + strings.Repeat("l", 43) + `","administrators":[]}`} {
		require.Error(t, read(bad), bad)
	}
	for _, point := range []string{`{"version":0,"digest":"` + strings.Repeat("0", 64) + `"}`, `{"version":1,"digest":"a"}`} {
		require.Error(t, read(strings.TrimSuffix(string(good), "}")+`,"checkpoint":`+point+"}"))
	}
	_, err = ReadTrust(file + "x")
	require.Error(t, err)
}

// A key that was taken away signs the changes anew from the first. The checkpoint shows it.
func TestCheckpoint_StopsAKeyThatWasTakenAway(t *testing.T) {
	w := open(t)
	public, key := pair(t)
	old := w.key
	w.take(Change{Members: []Entry{w.entry(Active, true)}})
	w.take(Change{Administrators: []string{public}})
	w.key = key
	at := Checkpoint{Version: 2, Digest: w.list.Digest}
	w.take(Change{NewRound: true})
	forged := open(t)
	forged.trust, forged.key = w.trust, old
	forged.list = forged.trust.Start()
	forged.take(Change{Members: []Entry{forged.entry(Active, true)}})
	_, err := w.trust.Replay(forged.all)
	require.NoError(t, err, "without a checkpoint it holds")
	// What the true administrators signed after it still fits behind the forged beginning.
	whole := append(append([]Signed{}, forged.all...), w.all[1:]...)
	_, err = w.trust.Replay(whole)
	require.NoError(t, err)

	w.trust.Checkpoint = &at
	require.NoError(t, w.trust.check())
	_, err = w.trust.Replay(w.all)
	require.NoError(t, err)
	for _, changes := range [][]Signed{forged.all, whole, w.all[:1], nil} {
		_, err = w.trust.Replay(changes)
		require.ErrorIs(t, err, ErrWentBack)
		d := &Directory{Trust: w.trust, From: &stored{all: changes, newest: int64(len(changes))}}
		_, err = d.List(t.Context())
		require.ErrorIs(t, err, ErrWentBack)
	}
}

func TestJoinSigned(t *testing.T) {
	public, key := pair(t)
	other, _ := pair(t)
	pin := []string{strings.Repeat("b", 20), strings.Repeat("a", 20)}
	s := SignJoin(key, "word", "a:1", "1", pin)
	require.True(t, JoinSigned(public, s, "word", "a:1", "1", []string{pin[1], pin[0]}))
	require.False(t, JoinSigned(other, s, "word", "a:1", "1", pin))
	require.False(t, JoinSigned(public, s, "work", "a:1", "1", pin))
	require.False(t, JoinSigned(public, s, "word", "b:1", "1", pin))
	require.False(t, JoinSigned(public, s, "word", "a:1", "2", pin))
	require.False(t, JoinSigned(public, s, "word", "a:1", "1", pin[:1]))
	require.False(t, JoinSigned(public, "", "word", "a:1", "1", pin))
}

type stored struct {
	all    []Signed
	newest int64
}

func (s *stored) Changes(_ context.Context, after int64) ([]Signed, int64, error) {
	if after >= int64(len(s.all)) {
		return nil, s.newest, nil
	}
	return s.all[after:], s.newest, nil
}

func TestDirectory_TakesNoListThatWentBack(t *testing.T) {
	w := open(t)
	a := w.entry(Active, true)
	w.take(Change{Members: []Entry{a}})
	from := &stored{}
	d := &Directory{Trust: w.trust, From: from}
	l, err := d.List(t.Context())
	require.NoError(t, err)
	require.Zero(t, l.Version)
	from.all, from.newest = w.all, 1
	w.take(Change{Members: []Entry{gone(a)}})
	l, err = d.List(t.Context())
	require.NoError(t, err)
	_, ok := l.Confirmed(a.ID)
	require.True(t, ok)
	from.all, from.newest = w.all, 2
	l, err = d.List(t.Context())
	require.NoError(t, err)
	_, ok = l.Confirmed(a.ID)
	require.False(t, ok)
	from.all, from.newest = w.all[:1], 1
	_, err = d.List(t.Context())
	require.ErrorIs(t, err, ErrWentBack)

	// A change that nobody signed is no change, and nothing after it counts.
	from.all, from.newest = append(w.all, Signed{Change: "{}"}), 3
	_, err = d.List(t.Context())
	require.ErrorIs(t, err, ErrSignature)
}
