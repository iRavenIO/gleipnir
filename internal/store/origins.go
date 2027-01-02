package store

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// originKey stands for the Idempotency-Key in the row of a run with an origin. No caller's key has a space.
func originKey(o domain.Origin) string { return "origin " + o.Product + " " + o.ID }

// takeOrigin gives the origin to the run, if it is free.
func (s *Store) takeOrigin(run string, o domain.Origin) rq.Stmt {
	return rq.Stmt{SQL: "INSERT INTO gleipnir_origins (tenant_id, product, id, run_id) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
		Args: []any{s.Tenant, o.Product, o.ID, run}}
}

// ByOrigin finds the run of an origin, or nil. Closed tells that it will never have one.
func (s *Store) ByOrigin(ctx context.Context, o domain.Origin) (run *domain.Run, closed bool, err error) {
	var n int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_origins WHERE tenant_id = ? AND product = ? AND id = ?" +
		" AND closed_at IS NOT NULL", Args: []any{s.Tenant, o.Product, o.ID}}, &n); err != nil || n > 0 {
		return nil, n > 0, err
	}
	found, err := s.runs(ctx, rq.Weak, " WHERE id = (SELECT run_id FROM gleipnir_origins WHERE tenant_id = ? AND product = ? AND id = ?)",
		s.Tenant, o.Product, o.ID)
	if err != nil || len(found) == 0 {
		return nil, false, err
	}
	return &found[0], false, nil
}

// CloseOrigin closes an origin that has no run, for good. It gives the run of one that has.
func (s *Store) CloseOrigin(ctx context.Context, o domain.Origin) (*domain.Run, error) {
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_origins (tenant_id, product, id, closed_at) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
		Args: []any{s.Tenant, o.Product, o.ID, s.now()}}); err != nil {
		return nil, err
	}
	run, _, err := s.ByOrigin(ctx, o)
	return run, err
}

// ForgetClosed removes the origins that were closed longer ago than they are kept.
func (s *Store) ForgetClosed(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM gleipnir_origins WHERE tenant_id = ? AND closed_at < ?",
		Args: []any{s.Tenant, s.now() - int64(domain.ClosedFor/time.Millisecond)}})
	return err
}
