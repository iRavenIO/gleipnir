package store

import (
	"context"
	"encoding/json"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// mark is an event in the row of its run: a change of its state, or a gap. That with which the output ends can hold a doubt.
type mark struct {
	Position int64   `json:"position"`
	At       int64   `json:"at"`
	State    string  `json:"state,omitempty"`
	Cause    *string `json:"cause,omitempty"`
	// The level of the run, in its first event.
	Level     string        `json:"level,omitempty"`
	Asked     string        `json:"level_asked,omitempty"`
	LoweredBy string        `json:"level_lowered_by,omitempty"`
	Bytes     int64         `json:"bytes,omitempty"`
	Doubt     *domain.Doubt `json:"doubt,omitempty"`
}

func (m mark) text() string {
	b, _ := json.Marshal(m) // it holds nothing that JSON has no form for
	return string(b)
}

// Log gives what the database knows of the events of a run.
func (s *Store) Log(ctx context.Context, run string) (domain.Log, error) {
	var l domain.Log
	var text string
	var unmoved int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT r.marks, COALESCE(p.round, 0), COALESCE(p.position, 0)," +
		" EXISTS (SELECT 1 FROM gleipnir_unmoved WHERE run_id = r.id)" +
		" FROM gleipnir_runs r LEFT JOIN gleipnir_placements p ON p.tenant_id = r.tenant_id AND p.run_id = r.id WHERE r.tenant_id = ? AND r.id = ?",
		Args: []any{s.Tenant, run}}, &text, &l.Number.Round, &l.Number.Position, &unmoved); err != nil {
		return l, err
	}
	l.Unmoved = unmoved == 1
	var marks []mark
	if err := json.Unmarshal([]byte(text), &marks); err != nil {
		return l, err
	}
	for _, m := range marks {
		e := domain.Event{Position: m.Position, At: m.At, Type: domain.EventState, State: domain.State(m.State), Cause: m.Cause, Bytes: m.Bytes}
		if m.Level != "" {
			e.Given = &domain.GivenLevel{Level: m.Level, Asked: m.Asked, LoweredBy: m.LoweredBy}
		}
		if m.Doubt != nil {
			l.Doubt = m.Doubt
		}
		if m.State == "" {
			e.Type = domain.EventGap
		}
		l.Marks = append(l.Marks, e)
	}
	return l, nil
}

// Unmoved gives output that an older release kept in rows: the first events of one run, or none.
func (s *Store) Unmoved(ctx context.Context, limit int) (domain.Run, []domain.Event, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT u.run_id, COALESCE(r.set_id, ''), u.position, u.happened_at, u.type, COALESCE(u.stream, '')," +
		" u.data, COALESCE(u.bytes, 0), COALESCE(u.in_store, 0) FROM gleipnir_unmoved u LEFT JOIN gleipnir_runs r ON r.id = u.run_id" +
		" WHERE u.run_id = (SELECT MIN(run_id) FROM gleipnir_unmoved) ORDER BY u.position LIMIT ?", Args: []any{limit}})
	if err != nil {
		return domain.Run{}, nil, err
	}
	var r domain.Run
	var out []domain.Event
	for rows.Next() {
		var e domain.Event
		var block int64
		if err := rows.Scan(&r.ID, &r.Set, &e.Position, &e.At, &e.Type, &e.Stream, &e.Data, &e.Bytes, &block); err != nil {
			return r, nil, err
		}
		e.Block = block == 1
		out = append(out, e)
	}
	return r, out, nil
}

// Moved removes the rows of output that is in the object store now.
func (s *Store) Moved(ctx context.Context, run string, last int64) error {
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_runs SET moved_at = ? WHERE id = ? AND EXISTS (SELECT 1 FROM gleipnir_unmoved WHERE run_id = ? AND position <= ?)",
			Args: []any{s.now(), run, run, last}},
		rq.Stmt{SQL: "DELETE FROM gleipnir_unmoved WHERE run_id = ? AND position <= ?", Args: []any{run, last}})
	return err
}
