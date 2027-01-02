package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

const runColumns = "SELECT id, owner, kind, level, image, command, limits, place, inputs, outputs, state, cause, created_at, ended_at, exit_status, bound, COALESCE(NULLIF(level_asked, ''), level), COALESCE(level_lowered_by, ''), COALESCE(parent, ''), COALESCE(origin, ''), scopes, given_keys, COALESCE(late, '')," +
	" CASE state WHEN 'lost' THEN (SELECT COALESCE(p.contact_at, p.ended_at) FROM gleipnir_placements p WHERE p.run_id = gleipnir_runs.id AND p.state = 'lost') END FROM gleipnir_runs"

// ended are the states behind which nothing comes. told are those that the member of the run gave: after lost its own word still counts.
const (
	ended = "('completed', 'failed', 'interrupted', 'lost')"
	told  = "('completed', 'failed', 'interrupted')"
)

func (s *Store) runs(ctx context.Context, level rq.Level, sql string, args ...any) ([]domain.Run, error) {
	rows, err := s.DB.Query(ctx, level, rq.Stmt{SQL: runColumns + sql, Args: args})
	if err != nil {
		return nil, err
	}
	out := []domain.Run{}
	for rows.Next() {
		var r domain.Run
		var command, limits, inputs, outputs, state, bound, origin, scopes, keys, late string
		if err := rows.Scan(&r.ID, &r.Owner, &r.Kind, &r.Level, &r.Image, &command, &limits, &r.Place, &inputs, &outputs, &state, &r.Cause,
			&r.CreatedAt, &r.EndedAt, &r.ExitStatus, &bound, &r.Asked, &r.LoweredBy, &r.Parent, &origin, &scopes, &keys, &late, &r.ContactAt); err != nil {
			return nil, err
		}
		r.State = domain.State(state)
		if err := errors.Join(json.Unmarshal([]byte(command), &r.Command), json.Unmarshal([]byte(limits), &r.Limits),
			json.Unmarshal([]byte(inputs), &r.Inputs), json.Unmarshal([]byte(outputs), &r.Outputs), json.Unmarshal([]byte(bound), &r.Bound),
			json.Unmarshal([]byte(scopes), &r.Scopes), json.Unmarshal([]byte(keys), &r.Keys)); err != nil {
			return nil, err
		}
		if origin != "" {
			if err := json.Unmarshal([]byte(origin), &r.Origin); err != nil {
				return nil, err
			}
		}
		if late != "" {
			if err := json.Unmarshal([]byte(late), &r.Late); err != nil {
				return nil, err
			}
		}
		out = append(out, r)
	}
	return out, nil
}

// Create puts a run into the queue. The same key with the same hash gives the run that is there. A parent that has ended or is to
// stop starts nothing. A run with an origin has no key: the origin gives the run that it has, whatever that one was asked for. has is
// what the run is given: the credential of a run with scopes, and the values of its keys.
func (s *Store) Create(ctx context.Context, r domain.Run, key, hash string, has ...domain.Sealed) (domain.Run, error) {
	if r.Outputs == nil {
		r.Outputs = []string{}
	}
	var texts [7]string
	for i, v := range []any{r.Command, r.Limits, r.Inputs, r.Outputs, append([]string{}, r.Bound...), append([]string{}, r.Scopes...), append([]domain.Key{}, r.Keys...)} {
		b, err := json.Marshal(v)
		if err != nil {
			return domain.Run{}, err
		}
		texts[i] = string(b)
	}
	if r.Asked == "" {
		r.Asked = r.Level
	}
	now := s.now()
	var token, values *string
	var tokenEnds *int64
	for _, h := range has {
		if c := h.Credential; c != nil {
			token, tokenEnds = &c.Sealed, &c.Ends
		}
		values = orNull(h.KeyValues)
	}
	var stmts []rq.Stmt
	var origin *string
	// A run is written only if its origin is free or its own.
	free, of := "", []any{}
	if o := r.Origin; o != nil {
		text, err := json.Marshal(o)
		if err != nil {
			return domain.Run{}, err
		}
		origin, key = orNull(string(text)), originKey(*o)
		stmts = append(stmts, s.takeOrigin(r.ID, *o))
		free, of = " AND EXISTS (SELECT 1 FROM gleipnir_origins WHERE tenant_id = ? AND product = ? AND id = ? AND run_id = ?)", []any{s.Tenant, o.Product, o.ID, r.ID}
	}
	if _, err := s.DB.Exec(ctx, append(stmts,
		rq.Stmt{SQL: "INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash," +
			" tenant_id, created_at, updated_at, bound, level_asked, level_lowered_by, parent, origin, scopes, credential, credential_ends_at, given_keys, key_values, marks) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, json_array(json(?))" +
			" WHERE (? = '' OR EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND owner = ? AND id = ? AND stop_asked_at IS NULL AND state NOT IN " + ended + "))" + free +
			" ON CONFLICT DO NOTHING",
			Args: append([]any{r.ID, r.Owner, r.Kind, r.Level, r.Image, texts[0], texts[1], texts[2], texts[3], r.Place, string(domain.Queued),
				key, hash, s.Tenant, now, now, texts[4], r.Asked, orNull(r.LoweredBy), orNull(r.Parent), origin, texts[5], token, tokenEnds, texts[6], values,
				mark{Position: 1, At: now, State: string(domain.Queued), Level: r.Level, Asked: r.Asked, LoweredBy: r.LoweredBy}.text(),
				r.Parent, s.Tenant, r.Owner, r.Parent}, of...)},
	)...); err != nil {
		return domain.Run{}, err
	}
	if r.Origin != nil {
		there, closed, err := s.ByOrigin(ctx, *r.Origin)
		switch {
		case err != nil:
			return domain.Run{}, err
		case closed:
			return domain.Run{}, ErrOriginClosed
		case there == nil:
			return domain.Run{}, errors.New("store: the origin that was taken is not there")
		}
		return *there, nil
	}
	first, err := s.ByKey(ctx, r.Owner, key, hash)
	if err == nil && first == nil && r.Parent != "" {
		return domain.Run{}, ErrParentOver
	}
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

// Runs lists the runs of an owner, the newest first, from the place behind beforeAt and beforeID. With a parent it lists only the
// runs that this one started.
func (s *Store) Runs(ctx context.Context, owner, parent string, beforeAt int64, beforeID string, limit int) ([]domain.Run, error) {
	sql, args := " WHERE tenant_id = ? AND owner = ?", []any{s.Tenant, owner}
	if parent != "" {
		sql += " AND parent = ?"
		args = append(args, parent)
	}
	if beforeID != "" {
		sql += " AND (created_at, id) < (?, ?)"
		args = append(args, beforeAt, beforeID)
	}
	return s.runs(ctx, rq.None, sql+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
}

// Move is one change of the state of a run. On is the placement under which the run is moved: only a queued run needs none.
// Position is that of its event.
type Move struct {
	Run      string
	From, To domain.State
	On       domain.Placement
	Cause    string
	// ExitStatus is for an end after a command that ended by itself.
	ExitStatus *int64
	Position   int64
	// LeftOut is how many bytes of output are nowhere. A gap then takes the position before Position.
	LeftOut int64
	// Doubt is the last output, if the object store did not answer.
	Doubt *domain.Doubt
	// Copy is for a run that no process may have started: the move holds only while this copy speaks for the member.
	Copy string
}

func orNull(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// under is the condition that a run is placed on this member under this number.
const under = "EXISTS (SELECT 1 FROM gleipnir_placements WHERE tenant_id = ? AND round = ? AND position = ? AND run_id = ? AND member_id = ?)"

func (s *Store) number(p domain.Placement) []any {
	return []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member}
}

// Move changes the state, and keeps the event of it, only if the state is still From and the run is placed as On says.
// Otherwise it answers ErrMoved. An end also ends the placement.
func (s *Store) Move(ctx context.Context, m Move) error {
	if !domain.Allowed(m.From, m.To) {
		return errors.New("store: a run never goes from " + string(m.From) + " to " + string(m.To))
	}
	now := s.now()
	var endedAt *int64
	if domain.Over(m.To) {
		endedAt = &now
	}
	m.On.Run = m.Run
	marks, args := "json_insert(marks, '$[#]', json(?))", []any{mark{Position: m.Position, At: now, State: string(m.To), Cause: orNull(m.Cause), Doubt: m.Doubt}.text()}
	if m.LeftOut > 0 {
		marks, args = "json_insert(marks, '$[#]', json(?), '$[#]', json(?))", append([]any{mark{Position: m.Position - 1, At: now, Bytes: m.LeftOut}.text()}, args...)
	}
	if endedAt != nil {
		marks += ", key_values = NULL"
	}
	sql := "UPDATE gleipnir_runs SET marks = " + marks + ", state = ?, cause = ?, updated_at = ?, ended_at = ?, exit_status = ?" +
		" WHERE tenant_id = ? AND id = ? AND state = ?"
	args = append(args, string(m.To), orNull(m.Cause), now, endedAt, m.ExitStatus, s.Tenant, m.Run, string(m.From))
	if m.From != domain.Queued {
		sql, args = sql+" AND "+under, append(args, s.number(m.On)...)
	}
	if m.Copy != "" {
		sql, args = sql+" AND "+speaks, append(args, s.Tenant, m.On.Member, m.Copy)
	}
	stmts := []rq.Stmt{{SQL: sql, Args: args}}
	if domain.Over(m.To) && m.From != domain.Queued {
		stmts = append(stmts, rq.Stmt{SQL: "UPDATE gleipnir_placements SET state = ?, ended_at = ? WHERE tenant_id = ? AND round = ? AND position = ?" +
			" AND run_id = ? AND member_id = ? AND state = ? AND EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ?)",
			Args: append(append([]any{string(domain.PlacementEnded), now}, s.number(m.On)...), string(domain.Placed), s.Tenant, m.Run, string(m.To))})
	}
	done, err := s.DB.Exec(ctx, stmts...)
	if err != nil {
		return err
	}
	if done[0].RowsAffected == 1 {
		return nil
	}
	// The first of two sendings may have done it.
	if m.From == domain.Queued {
		return s.is(ctx, m.Run, m.To)
	}
	return s.holds(ctx, m.On, m.To)
}

// holds answers nil if the run is in the state and placed so, and ErrMoved if not.
func (s *Store) holds(ctx context.Context, p domain.Placement, state domain.State) error {
	return s.is(ctx, p.Run, state, rq.Stmt{SQL: under, Args: s.number(p)})
}

func (s *Store) is(ctx context.Context, run string, state domain.State, also ...rq.Stmt) error {
	sql, args := "SELECT COUNT(*) FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ?", []any{s.Tenant, run, string(state)}
	for _, a := range also {
		sql, args = sql+" AND "+a.SQL, append(args, a.Args...)
	}
	var n int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: sql, Args: args}, &n); err != nil {
		return err
	}
	if n != 1 {
		return ErrMoved
	}
	return nil
}

// AskStop ends a run that waits in the queue, and asks the member that has another one to stop it. The runs that it started are
// stopped first. A repeat changes nothing.
func (s *Store) AskStop(ctx context.Context, run domain.Run, cause string) error {
	if domain.Over(run.State) {
		return nil
	}
	if run.Parent == "" {
		if err := s.stopAll(ctx, " AND parent = ?", run.ID); err != nil {
			return err
		}
	}
	return s.askStop(ctx, run, cause)
}

// StopOrphans stops the runs whose parent has ended, however that one ended.
func (s *Store) StopOrphans(ctx context.Context) error {
	return s.stopAll(ctx, " AND EXISTS (SELECT 1 FROM gleipnir_runs p WHERE p.id = gleipnir_runs.parent AND p.ended_at IS NOT NULL)")
}

func (s *Store) stopAll(ctx context.Context, which string, args ...any) error {
	found, err := s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND parent IS NOT NULL AND ended_at IS NULL AND stop_asked_at IS NULL"+which,
		append([]any{s.Tenant}, args...)...)
	for _, child := range found {
		err = errors.Join(err, s.askStop(ctx, child, domain.ParentCause))
	}
	return err
}

func (s *Store) askStop(ctx context.Context, run domain.Run, cause string) error {
	if run.State == domain.Queued {
		err := s.Move(ctx, Move{Run: run.ID, From: domain.Queued, To: domain.Interrupted, Cause: cause, Position: 2})
		if !errors.Is(err, ErrMoved) {
			return err
		}
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET stop_asked_at = ?, stop_cause = ? WHERE tenant_id = ? AND id = ? AND stop_asked_at IS NULL" +
		" AND state NOT IN " + ended, Args: []any{s.now(), cause, s.Tenant, run.ID}})
	return err
}
