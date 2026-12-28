package store

import (
	"context"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Parts lists what arrived of an input, in order.
func (s *Store) Parts(ctx context.Context, run, input string) ([]domain.InputPart, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT position, bytes, sha256, object FROM gleipnir_input_parts" +
		" WHERE run_id = ? AND input = ? ORDER BY position", Args: []any{run, input}})
	if err != nil {
		return nil, err
	}
	var out []domain.InputPart
	for rows.Next() {
		var p domain.InputPart
		if err := rows.Scan(&p.Position, &p.Bytes, &p.SHA256, &p.Object); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// AddPart notes a part whose bytes are in the object store, if it begins where the last one ended and the run still takes
// inputs. It tells whether the part is there now.
func (s *Store) AddPart(ctx context.Context, run, input string, p domain.InputPart) (bool, error) {
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_input_parts (run_id, input, position, bytes, sha256, object, created_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state IN (?, ?, ?))" +
		" AND (SELECT COALESCE(SUM(bytes), 0) FROM gleipnir_input_parts WHERE run_id = ? AND input = ?) = ? ON CONFLICT DO NOTHING",
		Args: []any{run, input, p.Position, p.Bytes, p.SHA256, p.Object, s.now(), s.Tenant, run, string(domain.Queued), string(domain.Preparing),
			string(domain.Waiting), run, input, p.Position}}); err != nil {
		return false, err
	}
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_input_parts WHERE run_id = ? AND input = ? AND object = ?",
		Args: []any{run, input, p.Object}}, &n)
	return n == 1, err
}

// KeepResult notes the parts of the result of a run that ends. Their bytes are in the object store already. It answers
// ErrMoved when follower does not drive the run any more.
func (s *Store) KeepResult(ctx context.Context, run, follower string, parts []domain.ResultPart) error {
	stmts := make([]rq.Stmt, len(parts))
	for i, p := range parts {
		stmts[i] = rq.Stmt{SQL: "INSERT INTO gleipnir_results (run_id, number, name, bytes, sha384, created_at)" +
			" SELECT ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state = ? AND follower = ?)" +
			" ON CONFLICT DO NOTHING",
			Args: []any{run, p.Number, p.Name, p.Bytes, p.SHA384, s.now(), s.Tenant, run, string(domain.Ending), follower}}
	}
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return err
	}
	return s.holds(ctx, run, follower, domain.Ending)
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

// WithOldFiles lists runs that ended longer ago than files are kept and whose files were not removed yet.
func (s *Store) WithOldFiles(ctx context.Context, limit int) ([]string, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id FROM gleipnir_runs WHERE tenant_id = ? AND ended_at < ?" +
		" AND files_removed_at IS NULL ORDER BY ended_at LIMIT ?", Args: []any{s.Tenant, s.now() - domain.KeepFiles.Milliseconds(), limit}})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// ForgetFiles removes what names files of a run. Output in the object store becomes a gap. It comes before the removal of
// the files, and FilesRemoved after it.
func (s *Store) ForgetFiles(ctx context.Context, run string) error {
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_events SET type = ?, stream = NULL, in_store = NULL WHERE run_id = ? AND in_store = 1",
			Args: []any{domain.EventGap, run}},
		rq.Stmt{SQL: "DELETE FROM gleipnir_input_parts WHERE run_id = ?", Args: []any{run}},
		rq.Stmt{SQL: "DELETE FROM gleipnir_results WHERE run_id = ?", Args: []any{run}})
	return err
}

// FilesRemoved notes that a run has no files any more.
func (s *Store) FilesRemoved(ctx context.Context, run string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET files_removed_at = ? WHERE tenant_id = ? AND id = ? AND files_removed_at IS NULL",
		Args: []any{s.now(), s.Tenant, run}})
	return err
}
