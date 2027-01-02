package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Credential gives the sealed credential of a run, and an empty one if it has none.
func (s *Store) Credential(ctx context.Context, run string) (c domain.SealedCredential, err error) {
	var scopes string
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT credential, credential_ends_at, scopes, COALESCE(parent, '') FROM gleipnir_runs" +
		" WHERE tenant_id = ? AND id = ? AND credential IS NOT NULL", Args: []any{s.Tenant, run}}, &c.Sealed, &c.Ends, &scopes, &c.Parent)
	if errs.Is(err, "not_found") {
		return domain.SealedCredential{}, nil
	}
	if err != nil {
		return c, err
	}
	return c, json.Unmarshal([]byte(scopes), &c.Scopes)
}

// KeyValues gives the sealed values of the keys of a run, and the run that they are sealed for: the run itself, or the one that started it
// and passed them on. Once that one has ended there are none.
func (s *Store) KeyValues(ctx context.Context, run string) (sealed, of string, err error) {
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT g.key_values, g.id FROM gleipnir_runs r JOIN gleipnir_runs g" +
		" ON g.tenant_id = r.tenant_id AND g.id = COALESCE(r.parent, r.id) WHERE r.tenant_id = ? AND r.id = ? AND g.key_values IS NOT NULL",
		Args: []any{s.Tenant, run}}, &sealed, &of)
	if errs.Is(err, "not_found") {
		return "", "", nil
	}
	return sealed, of, err
}

// SetCredential replaces the credential of a run that has one, if the new one ends later.
func (s *Store) SetCredential(ctx context.Context, run string, c domain.SealedCredential) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET credential = ?, credential_ends_at = ?" +
		" WHERE tenant_id = ? AND id = ? AND credential_ends_at < ?", Args: []any{c.Sealed, c.Ends, s.Tenant, run, c.Ends}})
	return err
}

// DropCredential forgets the credential of a run.
func (s *Store) DropCredential(ctx context.Context, run string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET credential = NULL, credential_ends_at = NULL WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, run}})
	return err
}

// Ending lists the runs whose program has not begun and whose credential ends before a time, but has not ended yet. One that a run started
// is not among them: its credential ends with that of its parent.
func (s *Store) Ending(ctx context.Context, before time.Time, limit int) ([]string, error) {
	return s.withCredential(ctx, " AND parent IS NULL AND state IN ('queued', 'preparing', 'waiting', 'starting') AND credential_ends_at BETWEEN ? AND ?", limit,
		s.now(), before.UnixMilli())
}

// Over lists the runs that have ended and still have a credential.
func (s *Store) Over(ctx context.Context, limit int) ([]string, error) {
	return s.withCredential(ctx, " AND state IN "+ended, limit)
}

func (s *Store) withCredential(ctx context.Context, which string, limit int, args ...any) ([]string, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id FROM gleipnir_runs WHERE tenant_id = ? AND credential_ends_at IS NOT NULL" + which +
		" ORDER BY credential_ends_at LIMIT ?", Args: append(append([]any{s.Tenant}, args...), limit)})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}
