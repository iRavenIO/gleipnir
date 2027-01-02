package controller

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/members"
)

// SecretName is the Secret that keeps who this cluster is. The install makes it empty, so the controller needs no right to make one.
const SecretName = "gleipnir-member"

var secrets = kube.Kind{Version: "v1", Plural: "secrets"}

// The values of the Secret.
const (
	keyPrivate = "private_key"
	keyID      = "id"
	keyMember  = "key"
	keyTrust   = "trust"
	// keySeen is the newest list that was seen. Whoever takes it out lets the controller take an older one.
	keySeen = "checkpoint"
	// keyStanding is what that list says of this member.
	keyStanding = "standing"
)

// Standing is what a member remembers of the newest list, for a start at which the installation does not answer.
type Standing struct {
	Round uint64 `json:"round"`
	// Alone says that no other member has a vote, and that this one has.
	Alone bool `json:"alone"`
}

type secret struct {
	Meta kube.Meta         `json:"metadata"`
	Data map[string][]byte `json:"data"`
}

// Identity is who a cluster is for its installation.
type Identity struct {
	ID, Key string
	Trust   members.Trust
	// Standing is empty before the first list.
	Standing Standing

	kube      *kube.Client
	namespace string
}

// Joining is what a join says of a cluster. Word is asked for only when the cluster has not joined.
type Joining struct {
	Word     func() (string, error)
	Version  string
	CoreKeys []string
}

// Identify gives who this cluster is, and joins the installation when it is nobody yet. Only one copy may call it at a time.
func Identify(ctx context.Context, k *kube.Client, namespace string, api *Installation, j Joining) (Identity, error) {
	var s secret
	if err := k.GetKind(ctx, secrets, namespace, SecretName, &s); err != nil {
		return Identity{}, err
	}
	me := Identity{ID: string(s.Data[keyID]), Key: string(s.Data[keyMember]), kube: k, namespace: namespace}
	if me.ID != "" {
		if err := json.Unmarshal(s.Data[keyTrust], &me.Trust); err != nil || me.Key == "" {
			return Identity{}, errors.New("controller: the Secret " + SecretName + " is not whole")
		}
		if seen := s.Data[keySeen]; len(seen) > 0 {
			me.Trust.Checkpoint = &members.Checkpoint{}
			if err := json.Unmarshal(seen, me.Trust.Checkpoint); err != nil {
				return Identity{}, errors.New("controller: the Secret " + SecretName + " is not whole")
			}
		}
		if standing := s.Data[keyStanding]; len(standing) > 0 {
			if err := json.Unmarshal(standing, &me.Standing); err != nil {
				return Identity{}, errors.New("controller: the Secret " + SecretName + " is not whole")
			}
		}
		return me, nil
	}
	word, err := j.Word()
	if err != nil {
		return Identity{}, err
	}
	if me.Trust, err = members.ReadWord(word); err != nil {
		return Identity{}, err
	}
	var m Member
	if err := k.GetKind(ctx, Members, namespace, MemberName, &m); err != nil {
		return Identity{}, err
	}
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		return Identity{}, err
	}
	in := struct {
		Protocol  int64    `json:"protocol"`
		Word      string   `json:"word"`
		PublicKey string   `json:"public_key"`
		CoreKeys  []string `json:"core_keys"`
		Address   string   `json:"address"`
		Version   string   `json:"version"`
		Signature string   `json:"signature"`
	}{members.Protocol, word, base64.StdEncoding.EncodeToString(public), j.CoreKeys, m.Spec.Address, j.Version,
		members.SignJoin(private, word, m.Spec.Address, j.Version, j.CoreKeys)}
	var out struct {
		ID          string `json:"id"`
		Key         string `json:"key"`
		Fingerprint string `json:"fingerprint"`
	}
	if err := api.call(ctx, "POST", "join", in, &out); err != nil {
		return Identity{}, err
	}
	// What the installation says of its own is not what an administrator should compare: the text is made here.
	print := me.Trust.Fingerprint(in.PublicKey, j.CoreKeys)
	if out.ID == "" || out.Key == "" || out.Fingerprint != print {
		return Identity{}, errors.New("controller: the installation answered the join with another fingerprint")
	}
	trust, err := json.Marshal(me.Trust)
	if err != nil {
		return Identity{}, err
	}
	me.ID, me.Key = out.ID, out.Key
	if err := me.keep(ctx, map[string][]byte{keyPrivate: private.Seed(), keyID: []byte(me.ID), keyMember: []byte(me.Key), keyTrust: trust}); err != nil {
		return Identity{}, err
	}
	m.Status.ID, m.Status.Fingerprint, m.Status.Version = me.ID, print, j.Version
	return me, sayMember(ctx, k, namespace, m.Status)
}

func (i *Identity) keep(ctx context.Context, values map[string][]byte) error {
	return i.kube.PatchKind(ctx, secrets, i.namespace, SecretName, false, map[string]any{"data": maps.Clone(values)}, nil)
}

// Remember makes the newest list the one that every later list must pass, also after a start.
func (i *Identity) Remember(ctx context.Context, l members.List) error {
	b, err := json.Marshal(members.Checkpoint{Version: l.Version, Digest: l.Digest})
	if err != nil {
		return err
	}
	me, confirmed := l.Confirmed(i.ID)
	standing, err := json.Marshal(Standing{Round: uint64(l.Round), Alone: confirmed && me.Vote && l.Voter == i.ID})
	if err != nil {
		return err
	}
	return i.keep(ctx, map[string][]byte{keySeen: b, keyStanding: standing})
}
