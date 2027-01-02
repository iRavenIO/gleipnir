package store

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Counted is what a member says of the calls of a run: those in the records of its log behind After and up to Read.
type Counted struct {
	On          domain.Placement
	After, Read int64
	Calls       []domain.Calls
	// Seal is there when the log was read to its end.
	Seal string
}

// Count keeps calls of a run that has not ended, once. It gives the record up to which calls are kept after it, which is not Read when
// another process of the member was first. over says that the member does not have the run, or that the run has ended.
func (s *Store) Count(ctx context.Context, c Counted) (read int64, over bool, err error) {
	still := "tenant_id = ? AND id = ? AND state NOT IN " + ended + " AND " + under
	which := append([]any{s.Tenant, c.On.Run}, s.number(c.On)...)
	if c.Read > c.After || c.Seal != "" {
		if c.Calls == nil {
			c.Calls = []domain.Calls{}
		}
		text, err := json.Marshal(c.Calls)
		if err != nil {
			return 0, false, err
		}
		var left, refused int64
		for _, n := range c.Calls {
			if n.Refused {
				refused += n.Count
			} else {
				left += n.Count
			}
		}
		if _, err := s.DB.Exec(ctx,
			rq.Stmt{SQL: "INSERT INTO gleipnir_calls (tenant_id, run_id, read, number, minute, host, refused, rule, count, failed, bytes_up, bytes_down)" +
				" SELECT r.tenant_id, r.id, ?, j.key, j.value ->> 'minute', COALESCE(j.value ->> 'host', ''), COALESCE(j.value ->> 'refused', 0), COALESCE(j.value ->> 'rule', '')," +
				" j.value ->> 'count', COALESCE(j.value ->> 'failed', 0), COALESCE(j.value ->> 'bytes_up', 0), COALESCE(j.value ->> 'bytes_down', 0)" +
				" FROM (SELECT tenant_id, id FROM gleipnir_runs WHERE calls_read = ? AND calls_seal IS NULL AND " + still + ") r, json_each(?) j",
				Args: append(append([]any{c.Read, c.After}, which...), string(text))},
			rq.Stmt{SQL: "UPDATE gleipnir_runs SET calls = MIN(calls + ?, 1 << 53), calls_refused = MIN(calls_refused + ?, 1 << 53), calls_read = ?, calls_seal = ? WHERE calls_read = ? AND calls_seal IS NULL AND " + still,
				Args: append([]any{left, refused, c.Read, orNull(c.Seal), c.After}, which...)}); err != nil {
			return 0, false, err
		}
	}
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT calls_read FROM gleipnir_runs WHERE " + still, Args: which}, &read)
	if errs.Is(err, "not_found") {
		return 0, true, nil
	}
	return read, false, err
}

// CallsOf are calls of one minute that are still to be recorded. Read and Number name them within the run.
type CallsOf struct {
	Run, Member  string
	Read, Number int64
	domain.Calls
}

// CallsToRecord gives calls that the ledger does not have yet.
func (s *Store) CallsToRecord(ctx context.Context, limit int) ([]CallsOf, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT c.run_id, COALESCE((SELECT p.member_id FROM gleipnir_placements p WHERE p.tenant_id = c.tenant_id AND p.run_id = c.run_id), '')," +
		" c.read, c.number, c.minute, c.host, c.refused, c.rule, c.count, c.failed, c.bytes_up, c.bytes_down FROM gleipnir_calls c" +
		" WHERE c.tenant_id = ? ORDER BY c.run_id, c.read, c.number LIMIT ?", Args: []any{s.Tenant, limit}})
	if err != nil {
		return nil, err
	}
	var out []CallsOf
	for rows.Next() {
		var c CallsOf
		var refused int64
		if err := rows.Scan(&c.Run, &c.Member, &c.Read, &c.Number, &c.Minute, &c.Host, &refused, &c.Rule, &c.Count, &c.Failed, &c.Up, &c.Down); err != nil {
			return nil, err
		}
		c.Refused = refused == 1
		out = append(out, c)
	}
	return out, nil
}

// CallsRecorded removes calls that the ledger has.
func (s *Store) CallsRecorded(ctx context.Context, done []CallsOf) error {
	if len(done) == 0 {
		return nil
	}
	args := []any{s.Tenant}
	for _, c := range done {
		args = append(args, c.Run, c.Read, c.Number)
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM gleipnir_calls WHERE tenant_id = ? AND (run_id, read, number) IN (VALUES " +
		strings.TrimSuffix(strings.Repeat("(?, ?, ?), ", len(done)), ", ") + ")", Args: args})
	return err
}

// EndsToRecord gives runs whose end the ledger does not have, the oldest first. The calls of a run are recorded before its end.
func (s *Store) EndsToRecord(ctx context.Context, limit int) ([]Fact, error) {
	return s.facts(ctx, "end_recorded_at IS NULL AND ended_at IS NOT NULL"+
		" AND NOT EXISTS (SELECT 1 FROM gleipnir_calls c WHERE c.tenant_id = gleipnir_runs.tenant_id AND c.run_id = gleipnir_runs.id)", "ended_at", limit)
}

// EndsRecorded notes that the ledger has the ends of the runs.
func (s *Store) EndsRecorded(ctx context.Context, runs []string) error {
	return s.told(ctx, "end_recorded_at", runs)
}
