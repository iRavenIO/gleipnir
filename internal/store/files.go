package store

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Parts lists what arrived of an input of a run or a set, in order.
func (s *Store) Parts(ctx context.Context, run, input string) ([]domain.InputPart, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT position, bytes, sha256, object, created_at FROM gleipnir_input_parts" +
		" WHERE run_id = ? AND input = ? ORDER BY position", Args: []any{run, input}})
	if err != nil {
		return nil, err
	}
	var out []domain.InputPart
	for rows.Next() {
		var p domain.InputPart
		if err := rows.Scan(&p.Position, &p.Bytes, &p.SHA256, &p.Object, &p.At); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// AddPart notes a part whose bytes are in the object store, if it begins where the last one ended and the run or
// the set still takes inputs. It tells whether the part is there now.
func (s *Store) AddPart(ctx context.Context, run, input string, p domain.InputPart) (bool, error) {
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_input_parts (run_id, input, position, bytes, sha256, object, created_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ? WHERE (EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state IN (?, ?, ?))" +
		" OR EXISTS (SELECT 1 FROM gleipnir_sets WHERE tenant_id = ? AND id = ? AND state = ?))" +
		" AND (SELECT COALESCE(SUM(bytes), 0) FROM gleipnir_input_parts WHERE run_id = ? AND input = ?) = ? ON CONFLICT DO NOTHING",
		Args: []any{run, input, p.Position, p.Bytes, p.SHA256, p.Object, s.now(), s.Tenant, run, string(domain.Queued), string(domain.Preparing),
			string(domain.Waiting), s.Tenant, run, string(domain.SetPlanning), run, input, p.Position}}); err != nil {
		return false, err
	}
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_input_parts WHERE run_id = ? AND input = ? AND object = ?",
		Args: []any{run, input, p.Object}}, &n)
	return n == 1, err
}

// KeepResult notes the parts of the result of a run that ends. Their bytes are in the object store already. It answers
// ErrMoved when the run is not placed so.
func (s *Store) KeepResult(ctx context.Context, on domain.Placement, parts []domain.ResultPart) error {
	stmts := make([]rq.Stmt, len(parts))
	for i, p := range parts {
		stmts[i] = rq.Stmt{SQL: "INSERT INTO gleipnir_results (run_id, number, name, bytes, sha384, created_at)" +
			" SELECT ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ?) AND " + under +
			" ON CONFLICT DO NOTHING",
			Args: append([]any{on.Run, p.Number, p.Name, p.Bytes, p.SHA384, s.now(), s.Tenant, on.Run, string(domain.Ending)}, s.number(on)...)}
	}
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return err
	}
	return s.holds(ctx, on, domain.Ending)
}

// Result lists the parts of the result of a run, the patch first.
func (s *Store) Result(ctx context.Context, run string) ([]domain.ResultPart, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT number, name, bytes, sha384 FROM gleipnir_results WHERE run_id = ? ORDER BY number",
		Args: []any{run}})
	if err != nil {
		return nil, err
	}
	var out []domain.ResultPart
	for rows.Next() {
		var p domain.ResultPart
		if err := rows.Scan(&p.Number, &p.Name, &p.Bytes, &p.SHA384); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// movedAgo is much longer than one copy may take to move output.
const movedAgo = time.Hour

// WithOldFiles lists sets, and runs that belong to none, that ended longer ago than files are kept and whose files were
// not removed yet. Those with output that an older release kept in rows wait until it is moved, and
// movedAgo longer.
func (s *Store) WithOldFiles(ctx context.Context, limit int) ([]string, error) {
	const old = " WHERE tenant_id = ? AND ended_at < ? AND files_removed_at IS NULL"
	const waits = "(r.moved_at > ? OR EXISTS (SELECT 1 FROM gleipnir_unmoved u WHERE u.run_id = r.id))"
	before, moved := s.now()-domain.KeepFiles.Milliseconds(), s.now()-movedAgo.Milliseconds()
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, ended_at FROM gleipnir_runs" + old + " AND set_id IS NULL" +
		" AND NOT EXISTS (SELECT 1 FROM gleipnir_runs r WHERE r.id = gleipnir_runs.id AND " + waits + ")" +
		" UNION ALL SELECT id, ended_at FROM gleipnir_sets" + old +
		" AND NOT EXISTS (SELECT 1 FROM gleipnir_runs r WHERE r.set_id = gleipnir_sets.id AND " + waits + ") ORDER BY ended_at LIMIT ?",
		Args: []any{s.Tenant, before, moved, s.Tenant, before, moved, limit}})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var id string
		var endedAt int64
		if err := rows.Scan(&id, &endedAt); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// ForgetFiles removes what names files of a run, or of a set and all its runs.
// It comes before the removal of the files, and FilesRemoved after it.
func (s *Store) ForgetFiles(ctx context.Context, id string) error {
	const of = " WHERE (run_id = ? OR run_id IN (SELECT id FROM gleipnir_runs WHERE set_id = ?))"
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "DELETE FROM gleipnir_input_parts" + of, Args: []any{id, id}},
		rq.Stmt{SQL: "DELETE FROM gleipnir_results" + of, Args: []any{id, id}})
	return err
}

// FilesRemoved notes that a run or a set has no files any more.
func (s *Store) FilesRemoved(ctx context.Context, run string) error {
	const removed = " SET files_removed_at = ? WHERE tenant_id = ? AND id = ? AND files_removed_at IS NULL"
	args := []any{s.now(), s.Tenant, run}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs" + removed, Args: args}, rq.Stmt{SQL: "UPDATE gleipnir_sets" + removed, Args: args})
	return err
}
