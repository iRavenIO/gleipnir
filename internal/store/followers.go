package store

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// forgetAfter is when the row of a follower that is gone is removed.
const forgetAfter = 24 * time.Hour

// Seen says that a follower lives.
func (s *Store) Seen(ctx context.Context, follower string) error {
	now := s.now()
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "INSERT INTO gleipnir_followers (id, tenant_id, seen_at) VALUES (?, ?, ?)" +
			" ON CONFLICT (id) DO UPDATE SET seen_at = excluded.seen_at", Args: []any{follower, s.Tenant, now}},
		rq.Stmt{SQL: "DELETE FROM gleipnir_followers WHERE tenant_id = ? AND seen_at < ?",
			Args: []any{s.Tenant, now - forgetAfter.Milliseconds()}})
	return err
}

const ofKind = " AND place IN (SELECT id FROM gleipnir_members WHERE kind = ?)"

// InQueue lists the oldest queued runs of the places of a kind, those that wait for inputs only if withInputs is set.
func (s *Store) InQueue(ctx context.Context, kind string, withInputs bool, limit int) ([]domain.Run, error) {
	without := ""
	if !withInputs {
		without = " AND inputs = '{}'"
	}
	return s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND state = ?"+without+ofKind+" ORDER BY created_at, id LIMIT ?",
		s.Tenant, string(domain.Queued), kind, limit)
}

// Held lists the runs that a follower drives, and which of them somebody asked to stop.
func (s *Store) Held(ctx context.Context, follower string) (held []domain.Run, stop map[string]bool, err error) {
	const of = " WHERE tenant_id = ? AND follower = ? AND state NOT IN " + ended
	if held, err = s.runs(ctx, rq.Weak, of, s.Tenant, follower); err != nil || len(held) == 0 {
		return nil, nil, err
	}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id FROM gleipnir_runs" + of + " AND stop_asked_at IS NOT NULL",
		Args: []any{s.Tenant, follower}})
	if err != nil {
		return nil, nil, err
	}
	stop = map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, nil, err
		}
		stop[id] = true
	}
	return held, stop, nil
}

const lost = "follower IS NOT NULL AND state NOT IN " + ended +
	" AND follower NOT IN (SELECT id FROM gleipnir_followers WHERE seen_at >= ?)"

// Adopt gives the runs whose follower was not seen for the time after to another follower, at most limit of them, and
// returns them.
func (s *Store) Adopt(ctx context.Context, follower, kind string, after time.Duration, limit int) ([]domain.Run, error) {
	since := s.now() - after.Milliseconds()
	found, err := s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND "+lost+ofKind+" ORDER BY created_at, id LIMIT ?",
		s.Tenant, since, kind, limit)
	if err != nil {
		return nil, err
	}
	var out []domain.Run
	for _, r := range found {
		if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET follower = ?, updated_at = ? WHERE tenant_id = ? AND id = ?" +
			" AND state = ? AND " + lost, Args: []any{follower, s.now(), s.Tenant, r.ID, string(r.State), since}}); err != nil {
			return out, err
		}
		if s.holds(ctx, r.ID, follower, r.State) == nil {
			out = append(out, r)
		}
	}
	return out, nil
}
