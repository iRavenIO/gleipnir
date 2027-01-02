package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/kube"
)

// relayPath is the way to the core of the base through the API server.
const relayPath = "/api/v1/namespaces/aviary-system/services/relay:session/proxy"

// Session is the connection of this process with the core of the base. Its key is new with each process and never leaves it.
type Session struct {
	*client.Client
	PublicKey string
	// Pin stands for the keys of the core.
	Pin string
}

// OpenSession takes what the core shows of itself, which a person brought here, and trusts no other core. The fingerprint that the cluster
// shows has to be that of these keys. name is the one by which the API server knows the controller: a credential is sealed only to a run that
// it made.
func OpenSession(ctx context.Context, k *kube.Client, name string, identity []byte) (*Session, error) {
	p, err := (&Work{Kube: k}).policy(ctx)
	if err != nil {
		return nil, err
	}
	key, public, err := client.NewKey()
	if err != nil {
		return nil, err
	}
	const keyFile, identityFile, caFile, tokenFile = "key", "identity", "ca", "token"
	place := client.Place{KeyFile: keyFile, IdentityFile: identityFile, Fingerprint: p.Status.Fingerprint, Relay: k.Server + relayPath, CreatedBy: name}
	if strings.HasPrefix(k.Server, "https://") {
		place.CAFile, place.TokenFile = caFile, tokenFile
	}
	c, err := place.OpenFrom(func(name string) ([]byte, error) {
		switch name {
		case keyFile:
			return key, nil
		case identityFile:
			return identity, nil
		case caFile:
			return k.Authority, nil
		}
		token, err := k.Token()
		return []byte(token), err
	})
	if err != nil {
		return nil, fmt.Errorf("the core of the base cannot be trusted: %w", err)
	}
	_, pin, found := strings.Cut(p.Status.Fingerprint, ":")
	if !found {
		return nil, errors.New("the base of this cluster shows no fingerprint of its core")
	}
	return &Session{Client: c, PublicKey: public, Pin: pin}, nil
}

// Program is part of Base.
func (s *Session) Program(ctx context.Context, id string, stdout, stderr uint64) (Program, error) {
	t, err := s.OpenTerminal(ctx, id, "main", stdout, stderr)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// Wrote is part of Base.
func (s *Session) Wrote(ctx context.Context, id string) (bytes [2]int64, known bool, err error) {
	err = s.Events(ctx, id, 0, func(e client.Event) error {
		if n, found := wrote(e.Data); e.Kind == "record" && found {
			bytes, known = n, true
		}
		return nil
	})
	return bytes, known, err
}

// Began is part of Base.
func (s *Session) Began(ctx context.Context, id string) (began bool, err error) {
	err = s.Events(ctx, id, 0, func(e client.Event) error {
		began = began || e.Kind == "record" && ofProgram(e.Data)
		return nil
	})
	return began, err
}
