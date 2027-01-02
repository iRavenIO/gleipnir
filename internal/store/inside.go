package store

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
)

// A member that lives inside `gleipnir follow` has no controller and no leader. It numbers its placements in the round 0, which no
// administrator signs, so they never meet those of the clusters.

// speaks is the condition of what a copy writes for such a member.
const speaks = "EXISTS (SELECT 1 FROM gleipnir_members WHERE tenant_id = ? AND id = ? AND copy = ?)"

// Speak lets a copy speak for the member with this name, if no other does or the other one has not called for the time silent.
// It gives the id of the member, or nothing when another copy speaks, and the last position of the round 0. What another
// copy had is cut off then: it may still live, so nobody starts it again.
func (s *Store) Speak(ctx context.Context, name, copy string, silent time.Duration) (member string, last int64, err error) {
	now := s.now()
	since := now - silent.Milliseconds()
	if _, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_placements SET cut_off_at = MAX(placed_at, COALESCE(m.last_call, 0)) FROM gleipnir_members m" +
			" WHERE m.tenant_id = ? AND m.name = ? AND (m.copy IS NULL OR m.copy <> ? AND m.last_call < ?)" +
			" AND gleipnir_placements.tenant_id = m.tenant_id AND gleipnir_placements.member_id = m.id AND gleipnir_placements.state = ?" +
			" AND gleipnir_placements.cut_off_at IS NULL",
			Args: []any{s.Tenant, name, copy, since, string(domain.Placed)}},
		rq.Stmt{SQL: "UPDATE gleipnir_members SET copy = ?, last_call = ? WHERE tenant_id = ? AND name = ? AND (copy IS NULL OR copy = ? OR last_call < ?)",
			Args: []any{copy, now, s.Tenant, name, copy, since}},
	); err != nil {
		return "", 0, err
	}
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, (SELECT COALESCE(MAX(position), 0) FROM gleipnir_placements WHERE tenant_id = ? AND round = 0)" +
		" FROM gleipnir_members WHERE tenant_id = ? AND name = ? AND copy = ?", Args: []any{s.Tenant, s.Tenant, name, copy}}, &member, &last)
	if errs.Is(err, "not_found") {
		err = nil
	}
	return member, last, err
}

// Silent says that a copy speaks for no member any more, so that another can at once.
func (s *Store) Silent(ctx context.Context, copy string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_members SET copy = NULL WHERE tenant_id = ? AND copy = ?", Args: []any{s.Tenant, copy}})
	return err
}

// InQueue lists the oldest queued runs of a member, those that wait for inputs only if withInputs is set.
func (s *Store) InQueue(ctx context.Context, member string, withInputs bool, limit int) ([]domain.Run, error) {
	without := ""
	if !withInputs {
		without = " AND inputs = '{}'"
	}
	return s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND state = ?"+without+" AND place = ? AND taken_by IS NULL ORDER BY created_at, id LIMIT ?",
		s.Tenant, string(domain.Queued), member, limit)
}

// PlaceInside places a queued run on the member for which the copy speaks. It answers ErrMoved when the run has
// another number or waits no more, when the number is taken, or when another copy speaks.
func (s *Store) PlaceInside(ctx context.Context, copy string, p domain.Placement) error {
	now := s.now()
	stmts := append([]rq.Stmt{{SQL: "INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at, needs_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ? AND place = ? AND taken_by IS NULL)" +
		" AND " + speaks + " ON CONFLICT DO NOTHING",
		Args: []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member, string(domain.Placed), now, now,
			s.Tenant, p.Run, string(domain.Queued), p.Member, s.Tenant, p.Member, copy}}}, s.onMember(p)...)
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return err
	}
	return s.holds(ctx, p, domain.Preparing)
}

// Mine is a run on a member for which a copy speaks.
type Mine struct {
	domain.Placement
	// Stop is the cause for its end when somebody asked to stop it, and empty otherwise.
	Stop string
}

// Inside lists the open placements on a member that no other copy made, and nothing unless copy speaks for the member.
func (s *Store) Inside(ctx context.Context, member, copy string) ([]Mine, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT p.round, p.position, p.run_id, p.member_id, r.owner, CASE WHEN r.stop_asked_at IS NULL THEN '' ELSE COALESCE(r.stop_cause, ?) END" +
		" FROM gleipnir_placements p JOIN gleipnir_runs r ON r.id = p.run_id" +
		" WHERE p.tenant_id = ? AND p.member_id = ? AND p.state = ? AND p.cut_off_at IS NULL AND r.state NOT IN " + ended + " AND " + speaks,
		Args: []any{domain.StoppedCause, s.Tenant, member, string(domain.Placed), s.Tenant, member, copy}})
	if err != nil {
		return nil, err
	}
	var out []Mine
	for rows.Next() {
		var m Mine
		if err := rows.Scan(&m.Number.Round, &m.Number.Position, &m.Run, &m.Member, &m.Owner, &m.Stop); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}
