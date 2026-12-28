package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Place is a row of gleipnir_places.
type Place struct{ ID, Kind, Name, DefaultLevel string }

// EnsurePlace makes a place unless one with this name is there.
func (s *Store) EnsurePlace(ctx context.Context, p Place) error {
	now := s.now()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_places (id, kind, name, default_level, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
		Args: []any{ids.New("plc"), p.Kind, p.Name, p.DefaultLevel, s.Tenant, now, now}})
	return err
}

// Place finds a place by its id; an empty id means the first place.
func (s *Store) Place(ctx context.Context, id string) (Place, error) {
	sql, args := "SELECT id, kind, name, default_level FROM gleipnir_places WHERE tenant_id = ?", []any{s.Tenant}
	if id != "" {
		sql += " AND id = ?"
		args = append(args, id)
	}
	var p Place
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: sql + " ORDER BY created_at, id LIMIT 1", Args: args},
		&p.ID, &p.Kind, &p.Name, &p.DefaultLevel)
	if errs.Is(err, "not_found") {
		return Place{}, ErrNoPlace
	}
	return p, err
}
