package store

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Fact is what the events of a run tell of it.
type Fact struct {
	Run, Owner, Parent string
	Origin             *domain.Origin
	domain.GivenLevel
	Place string
	State domain.State
	Cause *string
	// StartedAt is nil for a run whose command never ran.
	StartedAt, EndedAt, ExitStatus *int64
	// Calls left the run, and CallsRefused did not. Seal is the hash of the last seal under the log of its cluster, and empty when the
	// log did not come to its end here: then there can have been more calls.
	Calls, CallsRefused int64
	Seal                string
}

// The two conditions are those of the partial indexes in 0014_told.sql, word for word. Every way to a state leaves its mark in the
// row, so a run cannot start or end without its event being due.
const (
	startDue = "start_told_at IS NULL AND instr(marks, '\"state\":\"running\"') > 0"
	endDue   = "end_told_at IS NULL AND ended_at IS NOT NULL"
)

func (s *Store) facts(ctx context.Context, which, order string, limit int) ([]Fact, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, owner, COALESCE(parent, ''), COALESCE(origin, ''), level, COALESCE(NULLIF(level_asked, ''), level)," +
		" COALESCE(level_lowered_by, ''), place, state, cause, (SELECT json_extract(value, '$.at') FROM json_each(marks) WHERE json_extract(value, '$.state') = 'running' LIMIT 1)," +
		" ended_at, exit_status, calls, calls_refused, COALESCE(calls_seal, '') FROM gleipnir_runs WHERE tenant_id = ? AND " + which + " ORDER BY " + order + ", id LIMIT ?", Args: []any{s.Tenant, limit}})
	if err != nil {
		return nil, err
	}
	var out []Fact
	for rows.Next() {
		var f Fact
		var origin, state string
		if err := rows.Scan(&f.Run, &f.Owner, &f.Parent, &origin, &f.Level, &f.Asked, &f.LoweredBy, &f.Place, &state, &f.Cause, &f.StartedAt, &f.EndedAt,
			&f.ExitStatus, &f.Calls, &f.CallsRefused, &f.Seal); err != nil {
			return nil, err
		}
		f.State = domain.State(state)
		if origin != "" {
			if err := json.Unmarshal([]byte(origin), &f.Origin); err != nil {
				return nil, err
			}
		}
		out = append(out, f)
	}
	return out, nil
}

// StartsToTell gives runs whose command began and whose start was not told, the oldest first.
func (s *Store) StartsToTell(ctx context.Context, limit int) ([]Fact, error) {
	return s.facts(ctx, startDue, "created_at", limit)
}

// EndsToTell gives runs whose end was not told, the oldest first. The start of a run is told before its end.
func (s *Store) EndsToTell(ctx context.Context, limit int) ([]Fact, error) {
	return s.facts(ctx, endDue+" AND NOT ("+startDue+")", "ended_at", limit)
}

// StartsTold notes that the starts of the runs were told.
func (s *Store) StartsTold(ctx context.Context, runs []string) error {
	return s.told(ctx, "start_told_at", runs)
}

// EndsTold notes that the ends of the runs were told.
func (s *Store) EndsTold(ctx context.Context, runs []string) error {
	return s.told(ctx, "end_told_at", runs)
}

func (s *Store) told(ctx context.Context, column string, runs []string) error {
	if len(runs) == 0 {
		return nil
	}
	args := []any{s.now(), s.Tenant}
	for _, r := range runs {
		args = append(args, r)
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET " + column + " = ? WHERE tenant_id = ? AND " + column + " IS NULL AND id IN (" +
		strings.Join(slices.Repeat([]string{"?"}, len(runs)), ", ") + ")", Args: args})
	return err
}
