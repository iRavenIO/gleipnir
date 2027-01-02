package members

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/signed"
)

// The reasons for which no list is signed.
var (
	// ErrBehind says that a member knows more changes than are stored here.
	ErrBehind = errors.New("members: a member knows later changes, so the database was put back")
	// ErrNotLooked says that a member had a later list, and that no administrator has signed a look at the members since.
	ErrNotLooked = errors.New("members: a member had a later list, so the database was put back and an administrator must look at the members")
	// ErrOtherKey says that the key kept here is not the one that the members trust.
	ErrOtherKey = errors.New("members: the key that signs is not the one that the trust file or a signed change names")
)

// Document is something that was signed, with the key beside it.
type Document struct {
	Record []byte
	Key    signed.JWK
}

// Reported is what one member said of the lists that it has.
type Reported struct {
	Member string
	// Changes is the version of the newest change, and List the version of the newest signed list.
	Changes, List int64
}

// SignedToken is when a token was signed, for which key of the member and with which key of the list.
type SignedToken struct {
	Key, ListKey string
	At           time.Time
}

// Office is where the signed documents are kept.
type Office interface {
	// Sheet gives the newest list that was signed, or an empty one.
	Sheet(ctx context.Context) (Sheet, error)
	// KeepSheet keeps a list in the place of the one with the version before. It gives false when another copy was faster.
	KeepSheet(ctx context.Context, before int64, s Sheet, d Document) (bool, error)
	Reported(ctx context.Context) ([]Reported, error)
	Tokens(ctx context.Context) (map[string]SignedToken, error)
	KeepToken(ctx context.Context, t Token, listKey string, d Document) error
	// KeepTokensOf removes the tokens of all other members.
	KeepTokensOf(ctx context.Context, members []string) error
}

// Signer signs a record with the key of the installation.
type Signer interface {
	// Key gives the public key that signs now.
	Key(ctx context.Context) (signed.JWK, error)
	Sign(ctx context.Context, typ string, body []byte) ([]byte, error)
}

// Notary signs the list and the tokens. It can add nothing to the list: the members are what the administrators signed, and it checks
// that as each member does.
type Notary struct {
	Directory *Directory
	Office    Office
	Signer    Signer
	Clock     clock.Clock
}

// Pass signs what is due.
func (n *Notary) Pass(ctx context.Context) error {
	list, err := n.Directory.List(ctx)
	if err != nil {
		return err
	}
	key, err := n.Signer.Key(ctx)
	if err != nil {
		return err
	}
	public, err := key.Key()
	if err != nil {
		return err
	}
	if print, err := signed.Thumbprint(public); err != nil || print != list.ListKey {
		return errors.Join(ErrOtherKey, err)
	}
	if err := n.list(ctx, list, key); err != nil {
		return err
	}
	return n.tokens(ctx, list, key)
}

func (n *Notary) list(ctx context.Context, list List, key signed.JWK) error {
	last, err := n.Office.Sheet(ctx)
	if err != nil {
		return err
	}
	reported, err := n.Office.Reported(ctx)
	if err != nil {
		return err
	}
	highest := last.Version
	for _, r := range reported {
		// One that is gone has no say, or a stolen key could stop the list that takes it away.
		if _, ok := list.Confirmed(r.Member); !ok {
			continue
		}
		if r.Changes > list.Version {
			return ErrBehind
		}
		highest = max(highest, r.List)
	}
	if highest > last.Version && list.Looked <= last.Changes {
		return ErrNotLooked
	}
	now := n.Clock.Now()
	if last.Version > 0 && last.Changes == list.Version && last.Digest == list.Digest && now.Before(time.Unix(last.From, 0).Add(ListEvery)) && highest == last.Version {
		return nil
	}
	s := Sheet{Version: highest + 1, Changes: list.Version, Digest: list.Digest, From: now.Unix(), Until: now.Add(ListHolds).Unix()}
	d, err := n.sign(ctx, ListType, list, key, s, &Sheet{})
	if err != nil {
		return err
	}
	// When another copy was faster, its list stands.
	_, err = n.Office.KeepSheet(ctx, last.Version, s, d)
	return err
}

func (n *Notary) tokens(ctx context.Context, list List, key signed.JWK) error {
	have, err := n.Office.Tokens(ctx)
	if err != nil {
		return err
	}
	now := n.Clock.Now()
	var all []string
	for id := range list.Members {
		e, ok := list.Confirmed(id)
		if !ok {
			continue
		}
		all = append(all, id)
		t := NewToken(e, now)
		if h, there := have[id]; there && h.Key == t.Key && h.ListKey == list.ListKey && now.Before(h.At.Add(TokenEvery)) {
			continue
		}
		d, err := n.sign(ctx, TokenType, list, key, t, &Token{})
		if err != nil {
			return err
		}
		if err := n.Office.KeepToken(ctx, t, list.ListKey, d); err != nil {
			return err
		}
	}
	return n.Office.KeepTokensOf(ctx, all)
}

// sign signs and looks at the result as a member does, since the key can change between the two.
func (n *Notary) sign(ctx context.Context, typ string, list List, key signed.JWK, body, again any) (Document, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return Document{}, err
	}
	record, err := n.Signer.Sign(ctx, typ, b)
	if err != nil {
		return Document{}, err
	}
	if err := genuine(ctx, record, typ, list.installation, list.ListKey, key, again); err != nil {
		return Document{}, err
	}
	return Document{record, key}, nil
}
