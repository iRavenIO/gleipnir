package store

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

const setColumns = "SELECT id, owner, kind, adapter, scenario, level, limits, inputs, place, state, cause, stop_asked_at, created_at, ended_at FROM gleipnir_sets"

func (s *Store) sets(ctx context.Context, sql string, args ...any) ([]domain.Set, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: setColumns + sql, Args: args})
	if err != nil {
		return nil, err
	}
	var out []domain.Set
	for rows.Next() {
		var v domain.Set
		var limits, inputs, state string
		var stopAt *int64
		if err := rows.Scan(&v.ID, &v.Owner, &v.Kind, &v.Adapter, &v.Scenario, &v.Level, &limits, &inputs, &v.Place, &state, &v.Cause,
			&stopAt, &v.CreatedAt, &v.EndedAt); err != nil {
			return nil, err
		}
		v.State, v.StopAsked = domain.SetState(state), stopAt != nil
		if err := errors.Join(json.Unmarshal([]byte(limits), &v.Limits), json.Unmarshal([]byte(inputs), &v.Inputs)); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// CreateSet makes a set and its plan. The same key with the same hash gives the set that is there.
func (s *Store) CreateSet(ctx context.Context, v domain.Set, key, hash string) (domain.Set, error) {
	limits, err := json.Marshal(v.Limits)
	if err != nil {
		return domain.Set{}, err
	}
	inputs, err := json.Marshal(v.Inputs)
	if err != nil {
		return domain.Set{}, err
	}
	command, err := json.Marshal([]string{"plan", "--scenario", v.Scenario})
	if err != nil {
		return domain.Set{}, err
	}
	now := s.now()
	if _, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "INSERT INTO gleipnir_sets (id, owner, kind, adapter, scenario, level, limits, inputs, place, state, idempotency_key, request_hash," +
			" tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
			Args: []any{v.ID, v.Owner, v.Kind, v.Adapter, v.Scenario, v.Level, string(limits), string(inputs), v.Place, string(domain.SetPlanning),
				key, hash, s.Tenant, now, now}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_lines (set_id, number, name, command, outputs, state, created_at, updated_at)" +
			" SELECT id, 0, '', ?, ?, ?, ?, ? FROM gleipnir_sets WHERE id = ? ON CONFLICT DO NOTHING",
			Args: []any{string(command), `["` + domain.PlanFile + `"]`, string(domain.LineWaiting), now, now, v.ID}},
	); err != nil {
		return domain.Set{}, err
	}
	first, err := s.SetByKey(ctx, v.Owner, key, hash)
	if err == nil && first == nil {
		err = errors.New("store: the set that was written is not there")
	}
	if err != nil {
		return domain.Set{}, err
	}
	return *first, nil
}

// SetByKey finds the set that this key made, or nil.
func (s *Store) SetByKey(ctx context.Context, owner, key, hash string) (*domain.Set, error) {
	const of = " WHERE tenant_id = ? AND owner = ? AND idempotency_key = ?"
	found, err := s.sets(ctx, of, s.Tenant, owner, key)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	var was string
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT request_hash FROM gleipnir_sets" + of,
		Args: []any{s.Tenant, owner, key}}, &was); err != nil {
		return nil, err
	}
	if was != hash {
		return nil, ErrOtherRequest
	}
	return &found[0], nil
}

// Set reads one set of its owner. There is none for anybody else.
func (s *Store) Set(ctx context.Context, owner, id string) (*domain.Set, error) {
	found, err := s.sets(ctx, " WHERE tenant_id = ? AND owner = ? AND id = ?", s.Tenant, owner, id)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return &found[0], nil
}

// LiveSets lists the sets behind an id that have not ended.
func (s *Store) LiveSets(ctx context.Context, after string, limit int) ([]domain.Set, error) {
	return s.sets(ctx, " WHERE tenant_id = ? AND state NOT IN "+ended+" AND id > ? ORDER BY id LIMIT ?", s.Tenant, after, limit)
}

// Lines lists the plan of a set, its lines and its report, without their commands.
func (s *Store) Lines(ctx context.Context, set string) ([]domain.Line, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT number, name, state, cause, run_id FROM gleipnir_lines WHERE set_id = ? ORDER BY number",
		Args: []any{set}})
	if err != nil {
		return nil, err
	}
	var out []domain.Line
	for rows.Next() {
		var l domain.Line
		var state string
		var run *string
		if err := rows.Scan(&l.Number, &l.Name, &state, &l.Cause, &run); err != nil {
			return nil, err
		}
		l.State = domain.LineState(state)
		if run != nil {
			l.Run = *run
		}
		out = append(out, l)
	}
	return out, nil
}

// AskStopSet asks for the end of a set. A repeat changes nothing.
func (s *Store) AskStopSet(ctx context.Context, set string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_sets SET stop_asked_at = ? WHERE tenant_id = ? AND id = ? AND stop_asked_at IS NULL" +
		" AND state NOT IN " + ended, Args: []any{s.now(), s.Tenant, set}})
	return err
}

// AddLines writes the lines of the plan of a set that is planning, in parts that a write can hold. The same plan again
// changes nothing.
func (s *Store) AddLines(ctx context.Context, set string, lines []domain.PlanLine) error {
	const mostBytes, mostRows = 128 << 10, 100
	now := s.now()
	var stmts []rq.Stmt
	size := 0
	for i, l := range lines {
		command, err := json.Marshal(l.Command)
		if err != nil {
			return err
		}
		outputs := []byte("[]")
		if len(l.Outputs) > 0 {
			if outputs, err = json.Marshal(l.Outputs); err != nil {
				return err
			}
		}
		bytes := len(command) + len(outputs)
		if len(stmts) == mostRows || size > 0 && size+bytes > mostBytes {
			if _, err := s.DB.Exec(ctx, stmts...); err != nil {
				return err
			}
			stmts, size = nil, 0
		}
		size += bytes
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO gleipnir_lines (set_id, number, name, command, outputs, state, created_at, updated_at)" +
			" SELECT id, ?, ?, ?, ?, ?, ?, ? FROM gleipnir_sets WHERE tenant_id = ? AND id = ? AND state = ? ON CONFLICT DO NOTHING",
			Args: []any{i + 1, l.Name, string(command), string(outputs), string(domain.LineWaiting), now, now, s.Tenant, set, string(domain.SetPlanning)}})
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// BeginLines ends the planning of a set whose lines are all there.
func (s *Store) BeginLines(ctx context.Context, set string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_sets SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?",
		Args: []any{string(domain.SetRunning), s.now(), s.Tenant, set, string(domain.SetPlanning)}})
	return err
}

// BeginReport goes on to the report of a set whose lines have all ended, unless somebody asked to stop the set.
func (s *Store) BeginReport(ctx context.Context, set string) error {
	now := s.now()
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_sets SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ? AND stop_asked_at IS NULL" +
			" AND NOT EXISTS (SELECT 1 FROM gleipnir_lines WHERE set_id = ? AND state IN (?, ?))",
			Args: []any{string(domain.SetReporting), now, s.Tenant, set, string(domain.SetRunning), set, string(domain.LineWaiting), string(domain.LineRunning)}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_lines (set_id, number, name, command, outputs, state, created_at, updated_at)" +
			" SELECT id, ?, '', ?, ?, ?, ?, ? FROM gleipnir_sets WHERE tenant_id = ? AND id = ? AND state = ? ON CONFLICT DO NOTHING",
			Args: []any{domain.ReportLine, `["report"]`, `["` + domain.ReportFile + `"]`, string(domain.LineWaiting), now, now, s.Tenant, set,
				string(domain.SetReporting)}})
	return err
}

// LineEnds lists how the lines of a set ended and what they gave, in the order of the plan.
func (s *Store) LineEnds(ctx context.Context, set string) ([]domain.LineEnd, error) {
	const of = " WHERE l.set_id = ? AND l.number BETWEEN 1 AND ? ORDER BY l.number"
	args := []any{set, domain.ReportLine - 1}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT l.number, l.name, l.state, l.cause, COALESCE(l.run_id, ''), r.exit_status FROM gleipnir_lines l" +
		" LEFT JOIN gleipnir_runs r ON r.id = l.run_id" + of, Args: args})
	if err != nil {
		return nil, err
	}
	var out []domain.LineEnd
	at := map[int]int{}
	for rows.Next() {
		var l domain.LineEnd
		var state string
		if err := rows.Scan(&l.Number, &l.Name, &state, &l.Cause, &l.Run, &l.ExitStatus); err != nil {
			return nil, err
		}
		l.State = domain.LineState(state)
		at[l.Number] = len(out)
		out = append(out, l)
	}
	rows, err = s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT l.number, p.number, p.name, p.bytes, p.sha384 FROM gleipnir_lines l" +
		" JOIN gleipnir_results p ON p.run_id = l.run_id" + of + ", p.number", Args: args})
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var line int
		var p domain.ResultPart
		if err := rows.Scan(&line, &p.Number, &p.Name, &p.Bytes, &p.SHA384); err != nil {
			return nil, err
		}
		if i, there := at[line]; there && p.Name != domain.PatchPart {
			out[i].Outputs = append(out[i].Outputs, p)
		}
	}
	return out, nil
}

// Admit lets a line run if it waits, if fewer than LinesAtOnce lines of the set run, and if nobody asked to stop the set.
// This is the only way from waiting to running, so a line starts once.
func (s *Store) Admit(ctx context.Context, set string, number int) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_lines SET state = ?, updated_at = ? WHERE set_id = ? AND number = ? AND state = ?" +
		" AND (SELECT COUNT(*) FROM gleipnir_lines WHERE set_id = ? AND state = ?) < ?" +
		" AND EXISTS (SELECT 1 FROM gleipnir_sets WHERE tenant_id = ? AND id = ? AND stop_asked_at IS NULL AND state NOT IN " + ended + ")",
		Args: []any{string(domain.LineRunning), s.now(), set, number, string(domain.LineWaiting), set, string(domain.LineRunning), domain.LinesAtOnce,
			s.Tenant, set}})
	return err
}

// LineRun gives the run of a line that is running, and makes it if it is not there. However often this is asked, and by
// how many copies, there is one: its idempotency key names the set and the line, and has a space, which no caller can send.
func (s *Store) LineRun(ctx context.Context, set domain.Set, l domain.Line) (domain.Run, error) {
	if l.Run != "" {
		r, err := s.Run(ctx, set.Owner, l.Run)
		if err == nil && r == nil {
			err = errors.New("store: the run of a line is not there")
		}
		if err != nil {
			return domain.Run{}, err
		}
		return *r, nil
	}
	var command, outputs string
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT command, outputs FROM gleipnir_lines WHERE set_id = ? AND number = ?",
		Args: []any{set.ID, l.Number}}, &command, &outputs); err != nil {
		return domain.Run{}, err
	}
	r := domain.Run{ID: ids.New("run"), Owner: set.Owner, Kind: domain.KindCommand, Level: set.Level, Image: set.Adapter, Limits: set.Limits,
		Inputs: set.Inputs, Place: set.Place, Set: set.ID, Number: l.Number}
	if err := errors.Join(json.Unmarshal([]byte(command), &r.Command), json.Unmarshal([]byte(outputs), &r.Outputs)); err != nil {
		return domain.Run{}, err
	}
	r, err := s.Create(ctx, r, "set "+set.ID+" "+strconv.Itoa(l.Number)+" "+l.Name, "")
	if err != nil {
		return domain.Run{}, err
	}
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_lines SET run_id = ?, updated_at = ? WHERE set_id = ? AND number = ? AND run_id IS NULL",
		Args: []any{r.ID, s.now(), set.ID, l.Number}})
	return r, err
}

// EndLine ends a line that is in the state from.
func (s *Store) EndLine(ctx context.Context, set string, number int, from, to domain.LineState, cause string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_lines SET state = ?, cause = ?, updated_at = ? WHERE set_id = ? AND number = ? AND state = ?",
		Args: []any{string(to), orNull(cause), s.now(), set, number, string(from)}})
	return err
}

// StopWaiting ends the waiting lines of a set that somebody asked to stop.
func (s *Store) StopWaiting(ctx context.Context, set string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_lines SET state = ?, cause = ?, updated_at = ? WHERE set_id = ? AND state = ?" +
		" AND EXISTS (SELECT 1 FROM gleipnir_sets WHERE id = ? AND stop_asked_at IS NOT NULL)",
		Args: []any{string(domain.LineInterrupted), domain.StoppedSetCause, s.now(), set, string(domain.LineWaiting), set}})
	return err
}

// EndSet ends a set in the state from, once all its lines have ended.
func (s *Store) EndSet(ctx context.Context, set string, from, to domain.SetState, cause string) error {
	now := s.now()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_sets SET state = ?, cause = ?, updated_at = ?, ended_at = ? WHERE tenant_id = ? AND id = ?" +
		" AND state = ? AND NOT EXISTS (SELECT 1 FROM gleipnir_lines WHERE set_id = ? AND state IN (?, ?))",
		Args: []any{string(to), cause, now, now, s.Tenant, set, string(from), set, string(domain.LineWaiting), string(domain.LineRunning)}})
	return err
}
