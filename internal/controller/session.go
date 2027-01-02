package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
)

// relayPath is the way to the core of the base through the API server.
const relayPath = "/api/v1/namespaces/aviary-system/services/relay:session/proxy"

// Session is the connection of one owner with the core of the base. Its key is new with each process and never leaves it.
type Session struct {
	*client.Client
}

// Sessions are those of all owners on this cluster. Each goes through the relay as the account of its owner, so the cluster and the base
// refuse a call for the run of somebody else.
type Sessions struct {
	Owners *owners.Owners
	// Pin stands for the keys of the core.
	Pin string

	identity    []byte
	fingerprint string
	mu          sync.Mutex
	open        map[string]session
}

type session struct {
	*Session
	public string
}

// OpenSessions takes what the core shows of itself, which a person brought here, and trusts no other core. The fingerprint that the cluster
// shows has to be that of these keys.
func OpenSessions(ctx context.Context, o *owners.Owners, identity []byte) (*Sessions, error) {
	p, err := (&Work{Kube: o.Kube}).policy(ctx)
	if err != nil {
		return nil, err
	}
	_, pin, found := strings.Cut(p.Status.Fingerprint, ":")
	if !found {
		return nil, errors.New("the base of this cluster shows no fingerprint of its core")
	}
	s := &Sessions{Owners: o, Pin: pin, identity: identity, fingerprint: p.Status.Fingerprint, open: map[string]session{}}
	// A wrong file shows itself now and not with the first run. Nothing is sent here.
	if _, err := s.begin(o.Kube, ""); err != nil {
		return nil, err
	}
	return s, nil
}

// Of gives the session of the owner of a namespace, and its public key. The token of the owner is asked for with each connection, so a
// session may last longer than a token.
func (s *Sessions) Of(space string) (Base, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if is, ok := s.open[space]; ok {
		return is.Session, is.public, nil
	}
	is, err := s.begin(s.Owners.As(space), owners.User(space))
	if err != nil {
		return nil, "", err
	}
	s.open[space] = is
	return is.Session, is.public, nil
}

// Close ends all sessions.
func (s *Sessions) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, is := range s.open {
		is.Close()
	}
	clear(s.open)
}

// begin makes a session for the account that the API server knows by name. A credential is sealed only to a run that this account made.
func (s *Sessions) begin(k *kube.Client, name string) (session, error) {
	key, public, err := client.NewKey()
	if err != nil {
		return session{}, err
	}
	const keyFile, identityFile, caFile, tokenFile = "key", "identity", "ca", "token"
	place := client.Place{KeyFile: keyFile, IdentityFile: identityFile, Fingerprint: s.fingerprint, Relay: k.Server + relayPath, CreatedBy: name}
	if strings.HasPrefix(k.Server, "https://") {
		place.CAFile, place.TokenFile = caFile, tokenFile
	}
	c, err := place.OpenFrom(func(name string) ([]byte, error) {
		switch name {
		case keyFile:
			return key, nil
		case identityFile:
			return s.identity, nil
		case caFile:
			return k.Authority, nil
		}
		token, err := k.Token()
		return []byte(token), err
	})
	if err != nil {
		return session{}, fmt.Errorf("the core of the base cannot be trusted: %w", err)
	}
	return session{&Session{Client: c}, public}, nil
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
