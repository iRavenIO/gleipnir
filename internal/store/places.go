package store

import (
	"context"
	"encoding/json"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Place is a row of gleipnir_places.
type Place struct {
	ID, Kind, Name, DefaultLevel string
	// Adapters are the names of the images that it offers for the runs of a set.
	Adapters []string
}

// EnsurePlace makes a place unless one with this name is there. Its adapters are then those of p.
func (s *Store) EnsurePlace(ctx context.Context, p Place) error {
	if p.Adapters == nil {
		p.Adapters = []string{}
	}
	adapters, err := json.Marshal(p.Adapters)
	if err != nil {
		return err
	}
	now := s.now()
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_places (id, kind, name, default_level, adapters, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id, name) DO UPDATE SET adapters = excluded.adapters, updated_at = excluded.updated_at",
		Args: []any{ids.New("plc"), p.Kind, p.Name, p.DefaultLevel, string(adapters), s.Tenant, now, now}})
	return err
}

// Place finds a place by its id; an empty id means the first place.
func (s *Store) Place(ctx context.Context, id string) (Place, error) {
	sql, args := "SELECT id, kind, name, default_level, adapters FROM gleipnir_places WHERE tenant_id = ?", []any{s.Tenant}
	if id != "" {
		sql += " AND id = ?"
		args = append(args, id)
	}
	var p Place
	var adapters string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: sql + " ORDER BY created_at, id LIMIT 1", Args: args},
		&p.ID, &p.Kind, &p.Name, &p.DefaultLevel, &adapters)
	if errs.Is(err, "not_found") {
		return Place{}, ErrNoPlace
	}
	if err != nil {
		return Place{}, err
	}
	return p, json.Unmarshal([]byte(adapters), &p.Adapters)
}
