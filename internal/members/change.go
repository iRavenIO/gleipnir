package members

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/ids"
)

// State is a state of a member.
type State string

// The states of a member. The last is an end: an id that is gone is never used again.
const (
	Pending  State = "pending"
	Active   State = "active"
	Draining State = "draining"
	Gone     State = "gone"
)

const (
	signing   = "gleipnir member change v1\n"
	mostBytes = 64 << 10
	mostTags  = 64
	// OwnTags is the prefix of the tags that a cluster measures. Nobody can grant one.
	OwnTags = "gleipnir.iraven.io/"
)

// Entry is all that an administrator says of a member.
type Entry struct {
	ID        string   `json:"id"`
	State     State    `json:"state"`
	PublicKey string   `json:"public_key"`
	CorePin   []string `json:"core_pin"`
	Address   string   `json:"address"`
	Vote      bool     `json:"vote"`
	Tags      []string `json:"tags"`
	// Levels are the levels that runs get here; none means an ordinary pod alone.
	Levels []string `json:"levels,omitempty"`
	// ServeBelow is the level at which a run is served that asks for a higher one than Levels has, or empty for none.
	ServeBelow string `json:"serve_below,omitempty"`
	// KeySignature is the word of the key that the member had until now, when PublicKey is another one: SignKey. The list
	// does not keep it.
	KeySignature string `json:"key_signature,omitempty"`
}

// Offers are the levels that the member offers.
func (e Entry) Offers() []string {
	if len(e.Levels) == 0 {
		return []string{domain.LevelNormal}
	}
	return e.Levels
}

func (e Entry) levelsAllowed() bool {
	known := domain.Levels()
	for i, l := range e.Levels {
		if !slices.Contains(known, l) || slices.Contains(e.Levels[:i], l) {
			return false
		}
	}
	return e.Levels == nil || len(e.Levels) > 0
}

func (e Entry) counts() bool { return e.State == Active || e.State == Draining }

// Change is what an administrator signs. It carries whole entries, the version of the list that it makes, and the round
// after it, so that it can be taken once and never later.
type Change struct {
	Installation string  `json:"installation"`
	Version      int64   `json:"version"`
	Round        int64   `json:"round"`
	Members      []Entry `json:"members"`
	// NewRound asks for a higher round for the voter that stands.
	NewRound bool `json:"new_round,omitempty"`
	// OldIsDestroyed says that the cluster of the older round does not exist any more, so that nothing of it can run.
	OldIsDestroyed bool `json:"old_is_destroyed,omitempty"`
	// Administrators, if there are any, take the place of the keys that could sign until now.
	Administrators []string `json:"administrators,omitempty"`
	// ListKey, if there is one, takes the place of the key that signed the list until now.
	ListKey string `json:"list_key,omitempty"`
	// Patience is how many seconds a member goes on without a leader, from now on.
	Patience int64 `json:"patience,omitempty"`
	// Looked says that the administrator looked at the members after the database was put back.
	Looked bool `json:"looked,omitempty"`
}

// The bounds of a patience, in seconds.
const (
	LeastPatience = 10 * 60
	MostPatience  = 24 * 60 * 60
)

// Signed is a change as it was signed, byte for byte.
type Signed struct {
	Change    string `json:"change"`
	Key       string `json:"key"`
	Signature string `json:"signature"`
}

// Sign signs a change.
func Sign(c Change, key ed25519.PrivateKey) (Signed, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return Signed{}, err
	}
	public, ok := key.Public().(ed25519.PublicKey)
	if !ok {
		return Signed{}, errors.New("members: this is no key of an administrator")
	}
	return Signed{Change: string(b), Key: base64.StdEncoding.EncodeToString(public),
		Signature: base64.StdEncoding.EncodeToString(ed25519.Sign(key, []byte(signing+string(b))))}, nil
}

// The reasons for which a change is refused.
var (
	ErrSignature = errors.New("the change is not signed by a known administrator")
	ErrOld       = errors.New("the change is not made for the members as they are now")
	ErrSecond    = errors.New("another member is active, and this version works with one")
)

// Rule is a rule that a signed change breaks.
type Rule string

func (r Rule) Error() string { return "the change breaks the rule " + string(r) }

// List is what the signed changes say, one after another.
type List struct {
	Version, Round int64
	// Voter is the member with the vote, or empty.
	Voter          string
	Members        map[string]Entry
	Administrators []string
	// ListKey is the thumbprint of the key that signs the list.
	ListKey string
	// Patience is in seconds, or 0 while no change named one.
	Patience int64
	// Looked is the version of the last change with a look at the members.
	Looked int64
	// Digest names all the changes up to this one.
	Digest       string
	installation string
	checkpoint   *Checkpoint
	// keys names the member that had each public key ever, so that none comes back.
	keys map[string]string
}

// Start is the list before the first change.
func (t Trust) Start() List {
	return List{Members: map[string]Entry{}, Administrators: t.Administrators, ListKey: t.ListKey, keys: map[string]string{}, installation: t.Installation, checkpoint: t.Checkpoint}
}

// Confirmed gives the entry of a member that may call and get work.
func (l List) Confirmed(id string) (Entry, bool) {
	e, there := l.Members[id]
	return e, there && e.counts()
}

// Next gives the list after a change, or why the change is refused. l stays as it is.
func (l List) Next(s Signed) (List, error) {
	if !slices.Contains(l.Administrators, s.Key) || len(s.Change) > mostBytes {
		return l, ErrSignature
	}
	key, err := base64.StdEncoding.DecodeString(s.Key)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return l, ErrSignature
	}
	signature, err := base64.StdEncoding.Strict().DecodeString(s.Signature)
	if err != nil || !ed25519.Verify(key, []byte(signing+s.Change), signature) {
		return l, ErrSignature
	}
	var c Change
	if strict([]byte(s.Change), &c) != nil {
		return l, Rule("form")
	}
	if c.Installation != l.installation {
		return l, Rule("installation")
	}
	if c.Version != l.Version+1 {
		return l, ErrOld
	}
	next, err := l.with(c)
	if err != nil {
		return l, err
	}
	next.Digest = Hash(l.Digest + "\n" + s.Change)
	if p := l.checkpoint; p != nil && p.Version == next.Version && p.Digest != next.Digest {
		return l, ErrWentBack
	}
	return next, nil
}

// RoundAfter gives the round that a change must name.
func (l List) RoundAfter(c Change) (int64, error) {
	next, err := l.after(c)
	return next.Round, err
}

func (l List) with(c Change) (List, error) {
	next, err := l.after(c)
	if err == nil && c.Round != next.Round {
		return l, Rule("round")
	}
	return next, err
}

func (l List) after(c Change) (List, error) {
	next := List{Version: c.Version, Round: l.Round, Members: map[string]Entry{}, Administrators: l.Administrators,
		ListKey: l.ListKey, Patience: l.Patience, Looked: l.Looked, installation: l.installation, checkpoint: l.checkpoint, keys: maps.Clone(l.keys)}
	for id, e := range l.Members {
		next.Members[id] = e
	}
	if len(c.Members) == 0 && !c.NewRound && c.Administrators == nil && c.ListKey == "" && c.Patience == 0 && !c.Looked {
		return l, Rule("empty")
	}
	if c.Administrators != nil {
		if !administratorsAllowed(c.Administrators) {
			return l, Rule("administrators")
		}
		next.Administrators = c.Administrators
	}
	if c.ListKey != "" {
		if !ListKeyAllowed(c.ListKey) {
			return l, Rule("list_key")
		}
		next.ListKey = c.ListKey
	}
	if c.Looked {
		next.Looked = c.Version
	}
	if c.Patience != 0 {
		if c.Patience < LeastPatience || c.Patience > MostPatience {
			return l, Rule("patience")
		}
		next.Patience = c.Patience
	}
	seen := map[string]bool{}
	for _, e := range c.Members {
		if seen[e.ID] {
			return l, Rule("member_twice")
		}
		seen[e.ID] = true
		if err := l.allowed(e); err != nil {
			return l, err
		}
		// A key that a member had before is not its key again either.
		if of, used := next.keys[e.PublicKey]; used && (of != e.ID || e.PublicKey != l.Members[e.ID].PublicKey) {
			return l, Rule("key_used")
		}
		next.keys[e.PublicKey] = e.ID
		e.KeySignature = ""
		next.Members[e.ID] = e
	}
	standing, votes := 0, 0
	for id, e := range next.Members {
		if e.counts() {
			standing++
		}
		if e.Vote {
			next.Voter = id
			votes++
		}
	}
	var even error
	if votes > 0 && votes%2 == 0 {
		even = Rule("even_votes")
	}
	switch {
	case standing > 1:
		return l, errors.Join(ErrSecond, even)
	case even != nil:
		return l, even
	}
	switch {
	case next.Voter != "" && next.Voter != l.Voter:
		next.Round++
	case c.NewRound && next.Voter == "":
		return l, Rule("no_voter")
	case c.NewRound:
		next.Round++
	}
	return next, nil
}

var tagForm = regexp.MustCompile(`^[a-z0-9]([a-z0-9./_-]{0,126}[a-z0-9])?=[A-Za-z0-9._-]{1,128}$`)

// TagsAllowed tells whether these can be the tags of a member.
func TagsAllowed(tags []string) bool {
	return len(tags) <= mostTags && !slices.ContainsFunc(tags, func(t string) bool { return !tagForm.MatchString(t) })
}

// allowed asks what can be asked of one entry and the one before it.
func (l List) allowed(e Entry) error {
	switch {
	case !ids.Valid(e.ID, "mem"):
		return Rule("id")
	case e.State != Active && e.State != Draining && e.State != Gone:
		return Rule("state")
	case !ValidKey(e.PublicKey):
		return Rule("public_key")
	case !PinAllowed(e.CorePin) || !slices.Equal(Pin(e.CorePin), e.CorePin):
		return Rule("core_pin")
	case !AddressAllowed(e.Address):
		return Rule("address")
	case e.Vote && !e.counts():
		return Rule("vote")
	case !TagsAllowed(e.Tags) || slices.ContainsFunc(e.Tags, func(t string) bool { return strings.HasPrefix(t, OwnTags) }):
		return Rule("tags")
	case !e.levelsAllowed():
		return Rule("levels")
	case e.ServeBelow != "" && (e.ServeBelow != domain.LevelNormal || !slices.Contains(e.Offers(), domain.LevelNormal)):
		return Rule("serve_below")
	}
	before, there := l.Members[e.ID]
	switch {
	case e.KeySignature != "" && (!there || before.PublicKey == e.PublicKey):
		return Rule("old_key_signature")
	case !there:
	case before.State == Gone:
		return Rule("member_gone")
	case before.PublicKey != e.PublicKey && !KeySigned(l.installation, e.ID, before.PublicKey, e.PublicKey, e.KeySignature):
		return Rule("old_key_signature")
	case !slices.Equal(before.CorePin, e.CorePin):
		return Rule("core_pin")
	}
	return nil
}

// AddressAllowed tells whether other members could call this address: a host with a port, or nothing.
func AddressAllowed(a string) bool {
	if a == "" {
		return true
	}
	host, port, err := net.SplitHostPort(a)
	n, bad := strconv.Atoi(port)
	return err == nil && bad == nil && n > 0 && n < 1<<16 && len(a) <= 255 && host != "" && !strings.ContainsAny(host, "/@?# \t\r\n%")
}

// short tells whether the list has not come to its checkpoint.
func (l List) short() bool { return l.checkpoint != nil && l.Version < l.checkpoint.Version }

// Replay gives the list after all these changes, from the trust alone.
func (t Trust) Replay(changes []Signed) (List, error) {
	l := t.Start()
	for i, s := range changes {
		next, err := l.Next(s)
		if err != nil {
			return List{}, fmt.Errorf("change %d: %w", i+1, err)
		}
		l = next
	}
	if l.short() {
		return List{}, ErrWentBack
	}
	return l, nil
}

// Same tells whether two entries say the same.
func (e Entry) Same(o Entry) bool {
	return e.ID == o.ID && e.State == o.State && e.PublicKey == o.PublicKey && e.Address == o.Address && e.Vote == o.Vote &&
		slices.Equal(e.CorePin, o.CorePin) && slices.Equal(e.Tags, o.Tags) &&
		slices.Equal(e.Offers(), o.Offers()) && e.ServeBelow == o.ServeBelow
}
