package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Place is a member as the runs of callers see it: where they can go.
type Place struct {
	ID, Kind, Name string
	domain.Offer
	// Adapters are the names of the images that it offers for the runs of a set.
	Adapters []string
}

// EnsurePlace makes a member that no administrator confirms, which only a program built for tests has, unless one with
// this name is there. Its adapters are then those of p.
func (s *Store) EnsurePlace(ctx context.Context, p Place) error {
	if p.Adapters == nil {
		p.Adapters = []string{}
	}
	if p.Levels == nil {
		p.Levels = []string{domain.LevelNormal}
	}
	adapters, err := json.Marshal(p.Adapters)
	if err != nil {
		return err
	}
	levels, err := json.Marshal(p.Levels)
	if err != nil {
		return err
	}
	now := s.now()
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_members (id, kind, name, state, address, vote, public_key, core_pin," +
		" tags_measured, tags_stated, tags_granted, protocol, version, default_level, adapters, levels, serve_below, serve_below_by, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, ?, 'active', '', 0, '', '[]', '[]', '[]', '[]', 0, '', ?, ?, ?, ?, ?, ?, ?, ?)" +
		" ON CONFLICT (tenant_id, name) DO UPDATE SET adapters = excluded.adapters, levels = excluded.levels," +
		" serve_below = excluded.serve_below, serve_below_by = excluded.serve_below_by, updated_at = excluded.updated_at",
		Args: []any{ids.New("mem"), p.Kind, p.Name, domain.LevelNormal, string(adapters), string(levels), p.ServeBelow, orNull(p.By), s.Tenant, now, now}})
	return err
}

// Place finds a place by its id; an empty id means the first place. A cluster is none, since nothing gives it runs yet.
func (s *Store) Place(ctx context.Context, id string) (Place, error) {
	sql, args := "SELECT id, kind, name, adapters, levels, serve_below, COALESCE(serve_below_by, '') FROM gleipnir_members WHERE tenant_id = ? AND state = 'active' AND kind <> ?",
		[]any{s.Tenant, KindCluster}
	if id != "" {
		sql += " AND id = ?"
		args = append(args, id)
	}
	var p Place
	var adapters, levels string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: sql + " ORDER BY created_at, id LIMIT 1", Args: args},
		&p.ID, &p.Kind, &p.Name, &adapters, &levels, &p.ServeBelow, &p.By)
	if errs.Is(err, "not_found") {
		return Place{}, ErrNoPlace
	}
	if err != nil {
		return Place{}, err
	}
	return p, errors.Join(json.Unmarshal([]byte(adapters), &p.Adapters), json.Unmarshal([]byte(levels), &p.Levels))
}
