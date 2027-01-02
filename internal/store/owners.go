package store

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"fmt"
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/rq"
)

// newSpace gives a name with 100 random bits, in the letters that the name of a namespace may have.
func newSpace() string {
	var b [13]byte
	_, _ = rand.Read(b[:])
	return "gl-" + strings.ToLower(base32.StdEncoding.EncodeToString(b[:]))[:20]
}

// Spaces gives the name of each owner's namespace on the clusters, and makes one for an owner that has none. The same owner always gets the same
// name, also when two copies ask at once.
func (s *Store) Spaces(ctx context.Context, owners []string) (map[string]string, error) {
	owners = slices.Compact(slices.Sorted(slices.Values(owners)))
	out := make(map[string]string, len(owners))
	if len(owners) == 0 {
		return out, nil
	}
	read := func() error {
		marks, args := strings.TrimSuffix(strings.Repeat("?, ", len(owners)), ", "), []any{s.Tenant}
		for _, o := range owners {
			args = append(args, o)
		}
		rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT owner, space FROM gleipnir_owners WHERE tenant_id = ? AND owner IN (" + marks + ")", Args: args})
		if err != nil {
			return err
		}
		for rows.Next() {
			var owner, space string
			if err := rows.Scan(&owner, &space); err != nil {
				return err
			}
			out[owner] = space
		}
		return nil
	}
	if err := read(); err != nil || len(out) == len(owners) {
		return out, err
	}
	now := s.now()
	var add []rq.Stmt
	for _, o := range owners {
		if out[o] == "" {
			add = append(add, rq.Stmt{SQL: "INSERT INTO gleipnir_owners (tenant_id, owner, space, created_at) VALUES (?, ?, ?, ?) ON CONFLICT (tenant_id, owner) DO NOTHING",
				Args: []any{s.Tenant, o, newSpace(), now}})
		}
	}
	if _, err := s.DB.Exec(ctx, add...); err != nil {
		return nil, err
	}
	// The row that is there counts, not the name that was offered here.
	if err := read(); err != nil {
		return nil, err
	}
	if len(out) != len(owners) {
		return nil, fmt.Errorf("store: %d of %d owners have a namespace", len(out), len(owners))
	}
	return out, nil
}
