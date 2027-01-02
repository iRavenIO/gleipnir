package members

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/signed"
)

const (
	// ListType and TokenType are the kinds of what the installation signs for its members.
	ListType  = "gleipnir-members+jws"
	TokenType = "gleipnir-member-token+jws"

	// ListHolds is how long a signed list holds, and ListEvery how often it is signed again when nothing changed.
	ListHolds = 24 * time.Hour
	ListEvery = time.Hour
	// ahead is how far the clock of the installation may be in front of that of a member.
	ahead = time.Minute
)

var listKeyForm = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

// ListKeyAllowed tells whether k can be the thumbprint of a key.
func ListKeyAllowed(k string) bool { return listKeyForm.MatchString(k) }

// The reasons for which a member refuses a signed list.
var (
	ErrListKey     = errors.New("the list is not signed with the key that the word of the join named")
	ErrListOlder   = errors.New("the list is not newer than the one that is known")
	ErrListEnded   = errors.New("the list does not hold any more, or is from the future")
	ErrListChanges = errors.New("the list names other changes than those that came with it")
	ErrListForm    = errors.New("this is no signed list")
)

// Sheet is what the installation signs of the list: that these changes, and no later ones, are the members at this time. What the
// members are say the changes, each signed by an administrator.
type Sheet struct {
	Version int64 `json:"version"`
	// Changes and Digest name the changes up to the newest.
	Changes int64  `json:"changes"`
	Digest  string `json:"digest"`
	// From and Until are in seconds since 1970.
	From  int64 `json:"from"`
	Until int64 `json:"until"`
}

// Issuer is who signs for an installation. It is no address, since members can reach the installation under several.
func Issuer(installation string) string { return "gleipnir:" + installation }

// genuine gives the body of a record that the key of the list signed. key stands beside the record, and counts only when it has the thumbprint
// that is known here.
func genuine(ctx context.Context, record []byte, typ, installation, listKey string, key signed.JWK, body any) error {
	head, err := json.Marshal(map[string]any{"v": 1, "epoch": 1, "seq": 0, "kid": listKey})
	if err != nil {
		return err
	}
	r, err := signed.OpenRecord(ctx, record, signed.ExpectRecord{Type: typ, Issuer: Issuer(installation), Tenant: installation,
		OnCluster: &signed.Cluster{Head: head},
		Keys: func(_ context.Context, _, kid string) (*ecdsa.PublicKey, error) {
			if kid != listKey {
				return nil, signed.KeyUnknown
			}
			return key.Key()
		}})
	switch {
	case errors.Is(err, signed.KeyUnknown), errors.Is(err, signed.WrongSignature):
		return ErrListKey
	case err != nil:
		return errors.Join(ErrListForm, err)
	case strict(r.Body, body) != nil:
		return ErrListForm
	}
	return nil
}

// Listed is a list as the installation gives it.
type Listed struct {
	List json.RawMessage `json:"list"`
	Key  signed.JWK      `json:"key"`
	// Changes are the signed changes behind the version that was asked for.
	Changes []Signed `json:"changes"`
}

// Held is the list that a member holds.
type Held struct {
	List List
	// Sheet is the newest one that was taken, and empty before the first.
	Sheet Sheet
	// before are the keys that members had until the newest change of a key, and when this member learnt of it.
	before map[string]former
}

type former struct {
	key     string
	learned time.Time
}

// bothKeys is how long a member believes the key before beside the new one, so that no call fails while the list reaches everybody.
const bothKeys = 10 * time.Minute

// Take gives what is held after a list that came. The error says why the list is refused, and h stays as it is.
func (h Held) Take(ctx context.Context, in Listed, now time.Time) (Held, error) {
	next := Held{List: h.List, before: map[string]former{}}
	for id, f := range h.before {
		if now.Before(f.learned.Add(bothKeys)) {
			next.before[id] = f
		}
	}
	for _, s := range in.Changes {
		list, err := next.List.Next(s)
		if err != nil {
			return h, err
		}
		for id, e := range list.Members {
			if was, there := next.List.Members[id]; there && was.PublicKey != e.PublicKey {
				next.before[id] = former{was.PublicKey, now}
			}
		}
		next.List = list
	}
	if next.List.short() {
		return h, ErrWentBack
	}
	if err := genuine(ctx, in.List, ListType, next.List.installation, next.List.ListKey, in.Key, &next.Sheet); err != nil {
		return h, err
	}
	switch s := next.Sheet; {
	case s.Version <= h.Sheet.Version:
		return h, ErrListOlder
	case s.Changes != next.List.Version || s.Digest != next.List.Digest:
		return h, ErrListChanges
	case !now.Before(time.Unix(s.Until, 0)) || s.From > now.Add(ahead).Unix():
		return h, ErrListEnded
	}
	return next, nil
}

// Key tells whether a member may show this public key now. A member that is gone may show none.
func (h Held) Key(id, publicKey string, now time.Time) bool {
	e, ok := h.List.Confirmed(id)
	if !ok || publicKey == "" {
		return false
	}
	f, had := h.before[id]
	return e.PublicKey == publicKey || had && f.key == publicKey && now.Before(f.learned.Add(bothKeys))
}

// Changed tells whether a member finds its own entry with a key that is not its own. Somebody has its old key then.
func (h Held) Changed(id string, own ...string) bool {
	e, there := h.List.Members[id]
	if !there {
		return false
	}
	for _, k := range own {
		if e.PublicKey == k {
			return false
		}
	}
	return true
}

// keyText is what the old key of a member signs for the new one.
func keyText(installation, id, old, fresh string) []byte {
	return []byte(strings.Join([]string{"gleipnir member key v1", installation, id, old, fresh}, "\n"))
}

// SignKey signs the new public key of a member with the key that it has.
func SignKey(old ed25519.PrivateKey, installation, id, fresh string) string {
	public, _ := old.Public().(ed25519.PublicKey)
	return base64.StdEncoding.EncodeToString(ed25519.Sign(old, keyText(installation, id, base64.StdEncoding.EncodeToString(public), fresh)))
}

// KeySigned tells whether the holder of the old key signed the new one for this member.
func KeySigned(installation, id, old, fresh, signature string) bool {
	key, err := base64.StdEncoding.Strict().DecodeString(old)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return false
	}
	b, err := base64.StdEncoding.Strict().DecodeString(signature)
	return err == nil && ed25519.Verify(key, keyText(installation, id, old, fresh), b)
}
