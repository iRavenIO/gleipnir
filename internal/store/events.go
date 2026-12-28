package store

import (
	"context"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Append writes events of a running run, each with the position it holds. The bytes of an event with InStore are in the
// object store already. It answers ErrMoved when follower does not
// drive the run any more, and nothing is written then.
func (s *Store) Append(ctx context.Context, run, follower string, events []domain.Event) error {
	stmts := make([]rq.Stmt, len(events))
	for i, e := range events {
		var bytes, inStore *int64
		if e.Type == domain.EventGap {
			bytes = &e.Bytes
		}
		if e.InStore {
			size, one := int64(len(e.Data)), int64(1)
			bytes, inStore, e.Data = &size, &one, nil
		}
		stmts[i] = rq.Stmt{SQL: "INSERT INTO gleipnir_events (run_id, position, happened_at, type, stream, data, bytes, in_store)" +
			" SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ? AND follower = ?)" +
			" ON CONFLICT DO NOTHING",
			Args: []any{run, e.Position, e.At, e.Type, orNull(e.Stream), e.Data, bytes, inStore, s.Tenant, run, string(domain.Running), follower}}
	}
	done, err := s.DB.Exec(ctx, stmts...)
	if err != nil {
		return err
	}
	for _, d := range done {
		if d.RowsAffected != 1 {
			return s.holds(ctx, run, follower, domain.Running)
		}
	}
	return nil
}

// Events reads the events of a run behind a position, in order.
func (s *Store) Events(ctx context.Context, run string, after int64, limit int) ([]domain.Event, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT position, happened_at, type, state, cause, stream, data, bytes, in_store FROM gleipnir_events" +
		" WHERE run_id = ? AND position > ? ORDER BY position LIMIT ?", Args: []any{run, after, limit}})
	if err != nil {
		return nil, err
	}
	out := []domain.Event{}
	for rows.Next() {
		var e domain.Event
		var state, stream *string
		var bytes, inStore *int64
		if err := rows.Scan(&e.Position, &e.At, &e.Type, &state, &e.Cause, &stream, &e.Data, &bytes, &inStore); err != nil {
			return nil, err
		}
		if state != nil {
			e.State = domain.State(*state)
		}
		if stream != nil {
			e.Stream = *stream
		}
		if bytes != nil {
			e.Bytes = *bytes
		}
		e.InStore = inStore != nil
		out = append(out, e)
	}
	return out, nil
}

// LastPosition is the position of the last event of a run.
func (s *Store) LastPosition(ctx context.Context, run string) (int64, error) {
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(MAX(position), 0) FROM gleipnir_events WHERE run_id = ?", Args: []any{run}}, &n)
	return n, err
}
