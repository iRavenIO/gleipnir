package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/signed"
)

// KeyPrefix begins the names of the tables in which the key of the list is kept.
const KeyPrefix = "gleipnir_"

// Office keeps the signed list and the tokens of the members.
type Office struct{ *Store }

// Sheet gives the newest list that was signed, or an empty one.
func (o Office) Sheet(ctx context.Context) (members.Sheet, error) {
	s, _, err := o.Listed(ctx)
	return s, err
}

// Listed gives the newest list as it was signed. The version is 0 when there is none.
func (o Office) Listed(ctx context.Context) (members.Sheet, members.Document, error) {
	var s members.Sheet
	var at int64
	var document, key string
	there, err := o.maybe(ctx, rq.Stmt{SQL: "SELECT version, changes, digest, signed_at, document, key FROM gleipnir_member_list WHERE tenant_id = ?",
		Args: []any{o.Tenant}}, &s.Version, &s.Changes, &s.Digest, &at, &document, &key)
	if err != nil || !there {
		return members.Sheet{}, members.Document{}, err
	}
	s.From = at / 1000
	s.Until = s.From + int64(members.ListHolds/time.Second)
	d, err := documentOf(document, key)
	return s, d, err
}

// maybe reads one row, and tells whether there was one.
func (s *Store) maybe(ctx context.Context, q rq.Stmt, into ...any) (there bool, err error) {
	rows, err := s.DB.Query(ctx, rq.Weak, q)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		there, err = true, errors.Join(err, rows.Scan(into...))
	}
	return there, err
}

func documentOf(document, key string) (members.Document, error) {
	d := members.Document{Record: []byte(document)}
	return d, json.Unmarshal([]byte(key), &d.Key)
}

// KeepSheet keeps a list in the place of the one with the version before.
func (o Office) KeepSheet(ctx context.Context, before int64, s members.Sheet, d members.Document) (bool, error) {
	key, err := json.Marshal(d.Key)
	if err != nil {
		return false, err
	}
	if _, err := o.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_member_list (tenant_id, version, changes, digest, signed_at, document, key)" +
		" SELECT ?, ?, ?, ?, ?, ?, ? WHERE (SELECT COALESCE(MAX(version), 0) FROM gleipnir_member_list WHERE tenant_id = ?) = ?" +
		" ON CONFLICT (tenant_id) DO UPDATE SET version = excluded.version, changes = excluded.changes, digest = excluded.digest," +
		" signed_at = excluded.signed_at, document = excluded.document, key = excluded.key",
		Args: []any{o.Tenant, s.Version, s.Changes, s.Digest, s.From * 1000, string(d.Record), string(key), o.Tenant, before}}); err != nil {
		return false, err
	}
	_, now, err := o.Listed(ctx)
	return err == nil && string(now.Record) == string(d.Record), err
}

// Reported gives what each member said of the lists that it has.
func (o Office) Reported(ctx context.Context) ([]members.Reported, error) {
	rows, err := o.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, COALESCE(list_version, 0), list_seen FROM gleipnir_members WHERE tenant_id = ?", Args: []any{o.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []members.Reported
	for rows.Next() {
		var r members.Reported
		if err := rows.Scan(&r.Member, &r.Changes, &r.List); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// SawList notes the version of the newest signed list that a member has.
func (s *Store) SawList(ctx context.Context, id string, version int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_members SET list_seen = ? WHERE tenant_id = ? AND id = ? AND list_seen < ?",
		Args: []any{version, s.Tenant, id, version}})
	return err
}

// Tokens tells of each token when and for what it was signed.
func (o Office) Tokens(ctx context.Context) (map[string]members.SignedToken, error) {
	rows, err := o.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT member_id, key_hash, list_key, signed_at FROM gleipnir_member_tokens WHERE tenant_id = ?", Args: []any{o.Tenant}})
	if err != nil {
		return nil, err
	}
	out := map[string]members.SignedToken{}
	for rows.Next() {
		var id string
		var t members.SignedToken
		var at int64
		if err := rows.Scan(&id, &t.Key, &t.ListKey, &at); err != nil {
			return nil, err
		}
		t.At = time.UnixMilli(at)
		out[id] = t
	}
	return out, nil
}

// KeepToken keeps the newest token of a member.
func (o Office) KeepToken(ctx context.Context, t members.Token, listKey string, d members.Document) error {
	key, err := json.Marshal(d.Key)
	if err != nil {
		return err
	}
	_, err = o.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_member_tokens (member_id, tenant_id, key_hash, signed_at, list_key, document, key) VALUES (?, ?, ?, ?, ?, ?, ?)" +
		" ON CONFLICT (member_id) DO UPDATE SET key_hash = excluded.key_hash, signed_at = excluded.signed_at, list_key = excluded.list_key," +
		" document = excluded.document, key = excluded.key",
		Args: []any{t.Member, o.Tenant, t.Key, t.From * 1000, listKey, string(d.Record), string(key)}})
	return err
}

// KeepTokensOf removes the tokens of all members but these.
func (o Office) KeepTokensOf(ctx context.Context, all []string) error {
	args := []any{o.Tenant}
	for _, id := range slices.Sorted(slices.Values(all)) {
		args = append(args, id)
	}
	_, err := o.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM gleipnir_member_tokens WHERE tenant_id = ? AND member_id NOT IN (" +
		strings.TrimSuffix(strings.Repeat("?,", len(all)), ",") + ")", Args: args})
	return err
}

// Token gives the token of a member for the public key that it has, or nil when none was signed yet.
func (o Office) Token(ctx context.Context, e members.Entry) (*members.Document, error) {
	var document, key string
	there, err := o.maybe(ctx, rq.Stmt{SQL: "SELECT document, key FROM gleipnir_member_tokens WHERE tenant_id = ? AND member_id = ? AND key_hash = ?",
		Args: []any{o.Tenant, e.ID, members.Hash(e.PublicKey)}}, &document, &key)
	if err != nil || !there {
		return nil, err
	}
	d, err := documentOf(document, key)
	return &d, err
}

// ListKey gives the public key that signs the list now, or nil before the first one was made.
func (s *Store) ListKey(ctx context.Context) (*signed.JWK, error) {
	var key string
	there, err := s.maybe(ctx, rq.Stmt{SQL: "SELECT public_jwk FROM " + KeyPrefix + "signing_key WHERE state = 'live'"}, &key)
	if err != nil || !there {
		return nil, err
	}
	var out signed.JWK
	return &out, json.Unmarshal([]byte(key), &out)
}

// AskKey notes the new public key that a member asks for. An administrator signs it, or nobody does.
func (s *Store) AskKey(ctx context.Context, id, key, signature string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_members SET next_key = ?, next_key_signature = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{key, signature, s.Tenant, id}})
	return err
}

// Notarize signs what is due until ctx ends, and tells the log once why nothing can be signed.
func Notarize(ctx context.Context, n *members.Notary, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var told logx.Word
	for ctx.Err() == nil {
		why := logx.Word("")
		switch err := n.Pass(ctx); {
		case err == nil || ctx.Err() != nil:
		case errors.Is(err, members.ErrOtherKey):
			why = "members.list_key_differs"
		case errors.Is(err, members.ErrNotLooked), errors.Is(err, members.ErrBehind), errors.Is(err, members.ErrWentBack):
			why = "members.list_went_back"
		default:
			why = "members.list_not_signed"
		}
		if why != "" && why != told {
			logx.Event(ctx, why)
		}
		told = why
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}
