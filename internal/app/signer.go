package app

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/signed"
	"github.com/iRavenIO/odin/pkg/signed/keeper"
)

const (
	// NewListKey makes a new key for the list, after the old one was stolen or cannot be opened.
	NewListKey = "new-list-key"

	listSealKey = "odin-gleipnir-signing"
	listName    = "members"
	signEvery   = 5 * time.Second
)

// signer signs the list of the members with a key that only the account of follow can open at the key service.
type signer struct {
	keeper *keeper.Keeper
	store  *store.Store
}

func (p *program) signer(ctx context.Context) (*signer, error) {
	k, err := keeper.Open(ctx, keeper.Config{
		ReaderConfig: keeper.ReaderConfig{DB: p.db, Prefix: store.KeyPrefix, Cache: p.cache, Names: map[string]string{listName: "gleipnir:live:members"},
			Members: keeper.NoMembers(), OnBehind: func(ctx context.Context, behind bool) {
				if behind {
					logx.Event(ctx, "members.list_key_behind")
				}
			}},
		Sealer: p.keys, Clock: clock.System{}, SealKey: listSealKey, Issuer: members.Issuer(p.tenant), Tenant: p.tenant, IDPrefix: "glk",
		Keep: members.ListHolds, OnEpoch: func(context.Context, keeper.Epoch) error { return nil }})
	if err != nil {
		return nil, err
	}
	return &signer{k, p.store()}, nil
}

// Key gives the public key that signs now.
func (s *signer) Key(ctx context.Context) (signed.JWK, error) {
	k, err := s.store.ListKey(ctx)
	if err != nil {
		return signed.JWK{}, err
	}
	if k == nil {
		return signed.JWK{}, errors.New("there is no key for the list")
	}
	return *k, nil
}

// Sign signs a record.
func (s *signer) Sign(ctx context.Context, typ string, body []byte) ([]byte, error) {
	return s.keeper.SignRecord(ctx, typ, listName, body)
}

// print is the thumbprint of the key that signs now.
func (s *signer) print(ctx context.Context) (string, error) {
	k, err := s.Key(ctx)
	if err != nil {
		return "", err
	}
	public, err := k.Key()
	if err != nil {
		return "", err
	}
	return signed.Thumbprint(public)
}

// notarize keeps the list and the tokens signed until ctx ends.
func (p *program) notarize(ctx context.Context) {
	var s *signer
	told := false
	if !until(ctx, signEvery, func() bool {
		var err error
		if s, err = p.signer(ctx); err != nil && ctx.Err() == nil && !told {
			told = true
			logx.Event(ctx, "members.list_key_missing")
		}
		return err == nil
	}) {
		return
	}
	// An administrator compares it with what the API says before it goes into the trust file.
	if print, err := s.print(ctx); err == nil {
		logx.Event(ctx, "members.list_key", logx.Code(logx.Word(print)))
	}
	if d := p.directory(); d != nil {
		store.Notarize(ctx, &members.Notary{Directory: d, Office: store.Office{Store: p.store()}, Signer: s, Clock: clock.System{}}, signEvery)
	}
}

// newListKey makes a new key. No list is signed with it before an administrator has named it in a signed change.
func (p *program) newListKey(ctx context.Context) (string, error) {
	s, err := p.signer(ctx)
	if err != nil {
		return "", err
	}
	if _, err := s.keeper.Start(ctx, signed.Stolen, 0, "gleipnir "+NewListKey, ids.New("req"), keeper.NoHook()); err != nil {
		return "", err
	}
	return s.print(ctx)
}
