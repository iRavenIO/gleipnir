package store

import (
	"context"
	"slices"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Parts lists what arrived of an input of a run, in order.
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

// AddPart notes a part whose bytes are in the object store, if it begins where the last one ended and the run
// still takes inputs. It tells whether the part is there now.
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

// KeepPart notes one part of the result of a run, before its member tells the end. Its bytes are in the object store already. The first one under
// a number stands. It answers ErrNotPlaced when the run is not placed so, or has ended.
func (s *Store) KeepPart(ctx context.Context, on domain.Placement, p domain.ResultPart) error {
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_results (run_id, number, name, bytes, sha384, created_at)" +
		" SELECT ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND state NOT IN " + told + " AND late IS NULL) AND " + under +
		" ON CONFLICT DO NOTHING",
		Args: append([]any{on.Run, p.Number, p.Name, p.Bytes, p.SHA384, s.now(), s.Tenant, on.Run}, s.number(on)...)}); err != nil {
		return err
	}
	kept, err := s.Result(ctx, on.Run)
	if err == nil && !slices.Contains(kept, p) {
		err = ErrNotPlaced
	}
	return err
}

// Bringing gives a run to the member that has it and may bring its result: until the member told the end, also when the run was given up.
func (s *Store) Bringing(ctx context.Context, p domain.Placement) (domain.Run, error) {
	return s.heldRun(ctx, p, s.holdsIn(ctx, p, "('placed', 'lost')", told+" AND r.late IS NULL"))
}

// HeldRun gives a run to the member that Holds it.
func (s *Store) HeldRun(ctx context.Context, p domain.Placement) (domain.Run, error) {
	return s.heldRun(ctx, p, s.Holds(ctx, p))
}

func (s *Store) heldRun(ctx context.Context, p domain.Placement, err error) (domain.Run, error) {
	if err != nil {
		return domain.Run{}, err
	}
	found, err := s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND id = ?", s.Tenant, p.Run)
	if err == nil && len(found) != 1 {
		err = ErrNotPlaced
	}
	if err != nil {
		return domain.Run{}, err
	}
	return found[0], nil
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

// WithOldFiles lists runs that ended longer ago than files are kept and whose files were not removed yet. Those with output
// that an older release kept in rows wait until it is moved, and movedAgo longer.
func (s *Store) WithOldFiles(ctx context.Context, limit int) ([]string, error) {
	before, moved := s.now()-domain.KeepFiles.Milliseconds(), s.now()-movedAgo.Milliseconds()
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id FROM gleipnir_runs WHERE tenant_id = ? AND ended_at < ? AND files_removed_at IS NULL" +
		" AND COALESCE(moved_at, 0) <= ? AND NOT EXISTS (SELECT 1 FROM gleipnir_unmoved u WHERE u.run_id = gleipnir_runs.id) ORDER BY ended_at LIMIT ?",
		Args: []any{s.Tenant, before, moved, limit}})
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

// ForgetFiles removes what names files of a run. It comes before the removal of the files, and FilesRemoved after it.
func (s *Store) ForgetFiles(ctx context.Context, run string) error {
	_, err := s.DB.Exec(ctx,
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
