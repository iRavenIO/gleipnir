package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

const runColumns = "SELECT id, owner, kind, level, image, command, limits, place, inputs, outputs, state, cause, created_at, ended_at, exit_status, set_id, number, bound FROM gleipnir_runs"

const ended = "('completed', 'failed', 'interrupted')"

func (s *Store) runs(ctx context.Context, level rq.Level, sql string, args ...any) ([]domain.Run, error) {
	rows, err := s.DB.Query(ctx, level, rq.Stmt{SQL: runColumns + sql, Args: args})
	if err != nil {
		return nil, err
	}
	out := []domain.Run{}
	for rows.Next() {
		var r domain.Run
		var command, limits, inputs, outputs, state, bound string
		var set *string
		var number *int64
		if err := rows.Scan(&r.ID, &r.Owner, &r.Kind, &r.Level, &r.Image, &command, &limits, &r.Place, &inputs, &outputs, &state, &r.Cause,
			&r.CreatedAt, &r.EndedAt, &r.ExitStatus, &set, &number, &bound); err != nil {
			return nil, err
		}
		r.State = domain.State(state)
		if set != nil && number != nil {
			r.Set, r.Number = *set, int(*number)
		}
		if err := errors.Join(json.Unmarshal([]byte(command), &r.Command), json.Unmarshal([]byte(limits), &r.Limits),
			json.Unmarshal([]byte(inputs), &r.Inputs), json.Unmarshal([]byte(outputs), &r.Outputs), json.Unmarshal([]byte(bound), &r.Bound)); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// Create puts a run into the queue. The same key with the same hash gives the run that is there. A run of a set gets the
// folder of the set: the parts stay where they are.
func (s *Store) Create(ctx context.Context, r domain.Run, key, hash string) (domain.Run, error) {
	if r.Outputs == nil {
		r.Outputs = []string{}
	}
	var texts [5]string
	for i, v := range []any{r.Command, r.Limits, r.Inputs, r.Outputs, append([]string{}, r.Bound...)} {
		b, err := json.Marshal(v)
		if err != nil {
			return domain.Run{}, err
		}
		texts[i] = string(b)
	}
	var number *int64
	if r.Set != "" {
		n := int64(r.Number)
		number = &n
	}
	now := s.now()
	if _, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash," +
			" tenant_id, created_at, updated_at, set_id, number, bound) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
			Args: []any{r.ID, r.Owner, r.Kind, r.Level, r.Image, texts[0], texts[1], texts[2], texts[3], r.Place, string(domain.Queued),
				key, hash, s.Tenant, now, now, orNull(r.Set), number, texts[4]}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_events (run_id, position, happened_at, type, state)" +
			" SELECT ?, 1, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE id = ?) ON CONFLICT DO NOTHING",
			Args: []any{r.ID, now, domain.EventState, string(domain.Queued), r.ID}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_input_parts (run_id, input, position, bytes, sha256, object, created_at)" +
			" SELECT ?, input, position, bytes, sha256, object, created_at FROM gleipnir_input_parts" +
			" WHERE run_id = ? AND EXISTS (SELECT 1 FROM gleipnir_runs WHERE id = ?) ON CONFLICT DO NOTHING",
			Args: []any{r.ID, r.Set, r.ID}},
	); err != nil {
		return domain.Run{}, err
	}
	first, err := s.ByKey(ctx, r.Owner, key, hash)
	if err == nil && first == nil {
		err = errors.New("store: the run that was written is not there")
	}
	if err != nil {
		return domain.Run{}, err
	}
	return *first, nil
}

// ByKey finds the run that this key made, or nil.
func (s *Store) ByKey(ctx context.Context, owner, key, hash string) (*domain.Run, error) {
	const of = " WHERE tenant_id = ? AND owner = ? AND idempotency_key = ?"
	found, err := s.runs(ctx, rq.Weak, of, s.Tenant, owner, key)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	var was string
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT request_hash FROM gleipnir_runs" + of,
		Args: []any{s.Tenant, owner, key}}, &was); err != nil {
		return nil, err
	}
	if was != hash {
		return nil, ErrOtherRequest
	}
	return &found[0], nil
}

// Run reads one run of its owner. There is none for anybody else.
func (s *Store) Run(ctx context.Context, owner, id string) (*domain.Run, error) {
	found, err := s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND owner = ? AND id = ?", s.Tenant, owner, id)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return &found[0], nil
}

// Runs lists the runs of an owner, the newest first, from the place behind beforeAt and beforeID.
func (s *Store) Runs(ctx context.Context, owner string, beforeAt int64, beforeID string, limit int) ([]domain.Run, error) {
	sql, args := " WHERE tenant_id = ? AND owner = ?", []any{s.Tenant, owner}
	if beforeID != "" {
		sql += " AND (created_at, id) < (?, ?)"
		args = append(args, beforeAt, beforeID)
	}
	return s.runs(ctx, rq.None, sql+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
}

// Move is one change of the state of a run. Follower is who drives the run before it, and Next who does after it; an
// empty name is nobody. Position is that of its event.
type Move struct {
	Run            string
	From, To       domain.State
	Follower, Next string
	Cause          string
	// ExitStatus is for an end after a command that ended by itself.
	ExitStatus *int64
	Position   int64
}

func orNull(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// Move changes the state only if it is still From and Follower still drives the run. Otherwise it answers ErrMoved. No state
// changes without its event: if the position is not free, it answers ErrTaken.
func (s *Store) Move(ctx context.Context, m Move) error {
	if !domain.Allowed(m.From, m.To) {
		return errors.New("store: a run never goes from " + string(m.From) + " to " + string(m.To))
	}
	now := s.now()
	var endedAt *int64
	if m.To.Ended() {
		endedAt = &now
	}
	done, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_runs SET state = ?, cause = ?, follower = ?, updated_at = ?, ended_at = ?, exit_status = ?" +
			" WHERE tenant_id = ? AND id = ? AND state = ? AND follower IS ?" +
			" AND NOT EXISTS (SELECT 1 FROM gleipnir_events WHERE run_id = ? AND position = ?)",
			Args: []any{string(m.To), orNull(m.Cause), orNull(m.Next), now, endedAt, m.ExitStatus, s.Tenant, m.Run, string(m.From), orNull(m.Follower),
				m.Run, m.Position}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_events (run_id, position, happened_at, type, state, cause)" +
			" SELECT ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ? AND follower IS ?)" +
			" ON CONFLICT DO NOTHING",
			Args: []any{m.Run, m.Position, now, domain.EventState, string(m.To), orNull(m.Cause), s.Tenant, m.Run, string(m.To), orNull(m.Next)}},
	)
	if err != nil {
		return err
	}
	if done[0].RowsAffected == 1 {
		return nil
	}
	// The first of two sendings may have done it.
	if err := s.holds(ctx, m.Run, m.Next, m.To); !errors.Is(err, ErrMoved) {
		return err
	}
	if err := s.holds(ctx, m.Run, m.Follower, m.From); err != nil {
		return err
	}
	return ErrTaken
}

// holds answers nil if the run is in the state and follower drives it, and ErrMoved if not.
func (s *Store) holds(ctx context.Context, run, follower string, state domain.State) error {
	var n int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ?" +
		" AND follower IS ?", Args: []any{s.Tenant, run, string(state), orNull(follower)}}, &n); err != nil {
		return err
	}
	if n != 1 {
		return ErrMoved
	}
	return nil
}

// AskStop ends a run that nobody drives yet, and asks the follower of another one to stop it. A repeat changes nothing.
func (s *Store) AskStop(ctx context.Context, run domain.Run, cause string) error {
	if run.State.Ended() {
		return nil
	}
	if run.State == domain.Queued {
		err := s.Move(ctx, Move{Run: run.ID, From: domain.Queued, To: domain.Interrupted, Cause: cause, Position: 2})
		if !errors.Is(err, ErrMoved) {
			return err
		}
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET stop_asked_at = ? WHERE tenant_id = ? AND id = ? AND stop_asked_at IS NULL" +
		" AND state NOT IN " + ended, Args: []any{s.now(), s.Tenant, run.ID}})
	return err
}
