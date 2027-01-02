package store

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/rq"
)

const (
	// A term may be this much above the highest one seen, and one more for each mostOften since that one was seen.
	mostAbove = 10
	mostOften = 5 * time.Second
	// endsKnown is how long the log of the clusters keeps the ids of runs that ended.
	endsKnown = 24 * time.Hour
)

// The reasons for which a leader is refused.
var (
	ErrNotLeader  = errors.New("store: the member does not lead")
	ErrTermTooFar = errors.New("store: the term is too far above the last one")
	ErrWentBack   = errors.New("store: the log of the clusters went back")
	ErrNotPlaced  = errors.New("store: the member does not have the run under this number")
	ErrNotTaken   = errors.New("store: no such run was taken in, or it is not for this member")
	ErrPlaced     = errors.New("store: the run was placed in an earlier round")
	ErrOver       = errors.New("store: the run has ended, or somebody asked to stop it")
	ErrStarted    = errors.New("store: the run has begun")
	// ErrListMoved says that the members changed while the call was answered. It can be tried again.
	ErrListMoved = errors.New("store: the members changed")
)

// Restore says that this database was put back, and that the leader has not said yet what it holds. It names the life that
// ends with that.
type Restore string

func (r Restore) Error() string { return "store: this database was put back" }

// Leader is who calls, and what it says of itself. List is the checked list of members.
type Leader struct {
	Member string
	Term   int64
	// Seen is the last count of the calls to take that the leader was answered, or zero when it has none.
	Seen Count
	List members.List
}

// Count is how many calls to take were answered in one life of the database. A database that was put back counts fewer, or
// lives another life. No clock has a part in it.
type Count struct {
	Life string
	N    int64
}

func (c Count) String() string { return c.Life + "." + strconv.FormatInt(c.N, 10) }

var countForm = regexp.MustCompile(`^(lif_[0-9a-z]{26})\.([0-9]{1,15})$`)

// ReadCount reads what String wrote. An empty text is a leader that has no count.
func ReadCount(s string) (Count, bool) {
	m := countForm.FindStringSubmatch(s)
	if m == nil {
		return Count{}, s == ""
	}
	n, _ := strconv.ParseInt(m[2], 10, 64)
	return Count{m[1], n}, true
}

// leads is the condition of every write for a leader: its own statement, which came before, was accepted.
const leads = "EXISTS (SELECT 1 FROM gleipnir_leading WHERE tenant_id = ? AND round = ? AND term = ? AND leader = ?"

// places is leads for what gives or places a run.
const places = leads + " AND went_back = 0 AND restored_from IS NULL)"

func (s *Store) as(l Leader) []any { return []any{s.Tenant, l.List.Round, l.Term, l.Member} }

// fence gives the statements that accept the term of a leader or leave everything as it is. They hold only while the list
// of members is the one that was checked, so a leader that was replaced meanwhile gets nothing.
func (s *Store) fence(l Leader) []rq.Stmt {
	now := s.now()
	const same = "(SELECT MAX(version) FROM gleipnir_member_changes WHERE tenant_id = ?) = ?"
	// other is true when the leader counts what this database does not. While a restore is open, that is any count but the one that began it: the
	// leader gets no new one before the restore is over, so this database is a backup from the middle of it.
	const other = "? <> '' AND CASE WHEN restored_from IS NULL THEN life <> ? OR takes < ? ELSE restored_life <> ? OR restored_takes < ? END"
	seen := []any{l.Seen.Life, l.Seen.Life, l.Seen.N, l.Seen.Life, l.Seen.N}
	name := ids.New("lif")
	return []rq.Stmt{
		{SQL: "INSERT INTO gleipnir_leading (tenant_id, round, term, seen_at, lived_at, leader, went_back, life, takes, last_take)" +
			" SELECT ?, ?, 0, ?, 0, '', 0, ?, 0, '' WHERE " + same +
			" ON CONFLICT (tenant_id) DO UPDATE SET round = excluded.round, term = 0, seen_at = excluded.seen_at, leader = '', went_back = 0" +
			" WHERE excluded.round > gleipnir_leading.round",
			Args: []any{s.Tenant, l.List.Round, now, ids.New("lif"), s.Tenant, l.List.Version}},
		// lived_at on the right is still the moment before this call: the last at which this database is known to have lived.
		// Each restore gets a life of its own, so that a late call for another one changes nothing. The life before is in it, since this write
		// may arrive once more when the restore that it began is over.
		// A new round leaves it as it is, and one far ahead of this clock says nothing. The clock
		// of another copy may be a little ahead.
		{SQL: "UPDATE gleipnir_leading SET" +
			" restored_from = CASE WHEN " + other + " THEN CASE WHEN lived_at > ? THEN 0 ELSE MIN(lived_at, ?, COALESCE(restored_from, lived_at)) END ELSE restored_from END," +
			" restored_at = CASE WHEN " + other + " THEN ? ELSE restored_at END, life = CASE WHEN " + other +
			" THEN CASE WHEN restored_from IS NULL THEN ? || '/' || life ELSE ? END ELSE life END," +
			" restored_life = CASE WHEN " + other + " THEN ? ELSE restored_life END, restored_takes = CASE WHEN " + other + " THEN ? ELSE restored_takes END, term = ?, leader = ?, seen_at = ?, lived_at = ?" +
			" WHERE tenant_id = ? AND round = ? AND (term < ? OR term = ? AND leader = ?) AND ? <= term + ? + MAX(0, ? - seen_at) / ? AND " + same,
			Args: slices.Concat(seen, []any{now + domain.WrongClock.Milliseconds(), now}, seen, []any{now}, seen, []any{name, name}, seen, []any{l.Seen.Life}, seen,
				[]any{l.Seen.N, l.Term, l.Member, now, now, s.Tenant, l.List.Round, l.Term, l.Term, l.Member, l.Term, mostAbove, now, mostOften.Milliseconds(), s.Tenant, l.List.Version})},
	}
}

type leading struct {
	round, term, back int64
	leader            string
	count             Count
	from, at          *int64
}

// led tells whether the statements of fence accepted the leader, and why not.
func (s *Store) led(ctx context.Context, l Leader) (leading, error) {
	var n leading
	var version int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT round, term, life, takes, went_back, leader, restored_from, restored_at," +
		" (SELECT COALESCE(MAX(version), 0) FROM gleipnir_member_changes WHERE tenant_id = ?) FROM gleipnir_leading WHERE tenant_id = ?",
		Args: []any{s.Tenant, s.Tenant}}, &n.round, &n.term, &n.count.Life, &n.count.N, &n.back, &n.leader, &n.from, &n.at, &version)
	switch {
	case err != nil && !errs.Is(err, "not_found"):
		return n, err
	case version != l.List.Version:
		return n, ErrListMoved
	case err != nil:
		return n, err
	case n.round == l.List.Round && n.term == l.Term && n.leader == l.Member:
		return n, nil
	case n.round == l.List.Round && n.term < l.Term:
		return n, errors.Join(ErrTermTooFar, s.alarm(ctx, l.Member, "term_too_far"))
	}
	return n, ErrNotLeader
}

// placing is led for what gives or places a run.
func (n leading) placing() error {
	switch {
	case n.back != 0:
		return ErrWentBack
	case n.from != nil:
		return Restore(n.count.Life)
	}
	return nil
}

// alarm keeps what a member did that no honest controller does, for the administrators, and tells the log.
func (s *Store) alarm(ctx context.Context, member string, what logx.Word) error {
	logx.Event(ctx, "members.alarm", logx.Code(what), logx.ID(member))
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_members SET alarm = ?, alarm_at = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{string(what), s.now(), s.Tenant, member}})
	return err
}

// live are the states that are no end.
const live = "('queued', 'preparing', 'waiting', 'starting', 'running', 'ending')"

// Taken is a run as a leader sees it: never the command, the folder or a key.
type Taken struct {
	ID, Owner, Level string
	// Bound are the members that it may go to. An empty list means any.
	Bound []string
}

// ofClusters are the runs that wait for a cluster, or are on one.
const ofClusters = "place IN (SELECT id FROM gleipnir_members WHERE kind = '" + KindCluster + "')"

// Take takes at most limit runs out of the queue for the leader. Owners take turns: the next run is always one of the owner
// with the fewest runs on the clusters. A run whose folder has not come waits. It also gives the number of the call. The same id
// of a call gives the same runs again.
func (s *Store) Take(ctx context.Context, l Leader, call string, limit int) ([]Taken, Count, error) {
	standing, err := json.Marshal(confirmed(l.List))
	if err != nil {
		return nil, Count{}, err
	}
	now := s.now()
	stmts := append(s.fence(l),
		rq.Stmt{SQL: "WITH busy AS (SELECT r.owner, COUNT(*) AS runs FROM gleipnir_runs r WHERE r.tenant_id = ? AND r.state IN " + live +
			" AND r.taken_by IS NOT NULL AND NOT EXISTS (SELECT 1 FROM gleipnir_placements p WHERE p.tenant_id = r.tenant_id AND p.run_id = r.id" +
			" AND p.state <> ?) GROUP BY r.owner)" +
			" UPDATE gleipnir_runs SET taken_by = ?, taken_at = ?, turn = next.turn FROM (" +
			"SELECT q.id, ROW_NUMBER() OVER (PARTITION BY q.owner ORDER BY q.created_at, q.id) + COALESCE(busy.runs, 0) AS turn" +
			" FROM gleipnir_runs q LEFT JOIN busy ON busy.owner = q.owner WHERE q.tenant_id = ? AND q.state = ? AND q.taken_by IS NULL AND q." + ofClusters +
			" AND (q.bound = '[]' OR EXISTS (SELECT 1 FROM json_each(q.bound) b JOIN json_each(?) m ON b.value = m.value))" +
			" AND COALESCE(json_extract(q.inputs, '$.workspace.bytes'), 0) =" +
			" (SELECT COALESCE(SUM(i.bytes), 0) FROM gleipnir_input_parts i WHERE i.run_id = q.id AND i.input = ?)" +
			" AND NOT EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND taken_by = ?)" +
			" AND NOT EXISTS (SELECT 1 FROM gleipnir_leading WHERE tenant_id = ? AND last_take = ?) AND " + places +
			" ORDER BY turn, q.created_at, q.id LIMIT ?) AS next" +
			" WHERE gleipnir_runs.id = next.id AND gleipnir_runs.tenant_id = ? AND gleipnir_runs.taken_by IS NULL",
			Args: append(append([]any{s.Tenant, string(domain.Placed), call, now, s.Tenant, string(domain.Queued), string(standing), domain.Workspace,
				s.Tenant, call, s.Tenant, call}, s.as(l)...), limit, s.Tenant)},
		// This comes last and only once, so that a second sending of the call takes nothing more.
		rq.Stmt{SQL: "UPDATE gleipnir_leading SET takes = takes + 1, last_take = ? WHERE tenant_id = ? AND last_take <> ? AND " + places,
			Args: append([]any{call, s.Tenant, call}, s.as(l)...)},
	)
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return nil, Count{}, err
	}
	n, err := s.led(ctx, l)
	if err == nil {
		err = n.placing()
	}
	if err != nil {
		return nil, Count{}, err
	}
	found, err := s.taken(ctx, " WHERE tenant_id = ? AND taken_by = ?", s.Tenant, call)
	return found, n.count, err
}

func confirmed(l members.List) []string {
	out := []string{}
	for id := range l.Members {
		if _, ok := l.Confirmed(id); ok {
			out = append(out, id)
		}
	}
	return out
}

func (s *Store) taken(ctx context.Context, sql string, args ...any) ([]Taken, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, owner, level, bound FROM gleipnir_runs" + sql + " ORDER BY turn, created_at, id", Args: args})
	if err != nil {
		return nil, err
	}
	out := []Taken{}
	for rows.Next() {
		var t Taken
		var bound string
		if err := rows.Scan(&t.ID, &t.Owner, &t.Level, &bound); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(bound), &t.Bound); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, nil
}

// Open gives what a new leader must know: the runs that were taken in and have no placement, and the open placements of the
// round.
func (s *Store) Open(ctx context.Context, l Leader) ([]Taken, []domain.Placement, Count, error) {
	if _, err := s.DB.Exec(ctx, s.fence(l)...); err != nil {
		return nil, nil, Count{}, err
	}
	n, err := s.led(ctx, l)
	if err == nil {
		err = n.placing()
	}
	if err != nil {
		return nil, nil, Count{}, err
	}
	runs, err := s.taken(ctx, " WHERE tenant_id = ? AND state = ? AND taken_by IS NOT NULL"+
		" AND NOT EXISTS (SELECT 1 FROM gleipnir_placements p WHERE p.tenant_id = gleipnir_runs.tenant_id AND p.run_id = gleipnir_runs.id)",
		s.Tenant, string(domain.Queued))
	if err != nil {
		return nil, nil, Count{}, err
	}
	open, err := s.placements(ctx, " WHERE p.tenant_id = ? AND p.round = ? AND p.state = ? ORDER BY p.position", s.Tenant, l.List.Round, string(domain.Placed))
	return runs, open, n.count, err
}

func (s *Store) placements(ctx context.Context, sql string, args ...any) ([]domain.Placement, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT p.round, p.position, p.run_id, p.member_id, p.state, p.placed_at, p.needs_at, p.started_at," +
		" p.ended_at, p.cut_off_at, p.contact_at, COALESCE(r.owner, ''), COALESCE(r.state, ''), COALESCE(r.limits, '{}')" +
		" FROM gleipnir_placements p LEFT JOIN gleipnir_runs r ON r.id = p.run_id" + sql, Args: args})
	if err != nil {
		return nil, err
	}
	out := []domain.Placement{}
	for rows.Next() {
		var p domain.Placement
		var state, run, limits string
		if err := rows.Scan(&p.Number.Round, &p.Number.Position, &p.Run, &p.Member, &state, &p.PlacedAt, &p.NeedsAt, &p.StartedAt, &p.EndedAt, &p.CutOffAt, &p.ContactAt,
			&p.Owner, &run, &limits); err != nil {
			return nil, err
		}
		p.State, p.RunState = domain.PlacementState(state), domain.State(run)
		if err := json.Unmarshal([]byte(limits), &p.Limits); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// PlacementsOf lists the placements on a member, the newest number first, behind a number unless that is zero.
func (s *Store) PlacementsOf(ctx context.Context, member string, before domain.PlaceNumber, limit int) ([]domain.Placement, error) {
	sql, args := " WHERE p.tenant_id = ? AND p.member_id = ?", []any{s.Tenant, member}
	if before.Position > 0 {
		sql += " AND (p.round, p.position) < (?, ?)"
		args = append(args, before.Round, before.Position)
	}
	return s.placements(ctx, sql+" ORDER BY p.round DESC, p.position DESC LIMIT ?", append(args, limit)...)
}

// onMember gives the run to the member that has it under the number, if it still waits.
func (s *Store) onMember(p domain.Placement) []rq.Stmt {
	now := s.now()
	return []rq.Stmt{{SQL: "UPDATE gleipnir_runs SET state = ?, marks = json_insert(marks, '$[#]', json(?)), place = ?, updated_at = ?," +
		" taken_at = COALESCE(taken_at, ?), taken_by = COALESCE(taken_by, '') WHERE tenant_id = ? AND id = ? AND state = ? AND " + under,
		Args: append([]any{string(domain.Preparing), mark{Position: 2, At: now, State: string(domain.Preparing)}.text(), p.Member, now, now,
			s.Tenant, p.Run, string(domain.Queued)}, s.number(p)...)}}
}

func same(a, b domain.Placement) bool {
	return a.Number == b.Number && a.Run == b.Run && a.Member == b.Member
}

// Placed keeps that the leader gave a run to a member. The same words again change nothing.
func (s *Store) Placed(ctx context.Context, l Leader, p domain.Placement) error {
	stmts := append(s.fence(l), rq.Stmt{SQL: "INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND taken_by IS NOT NULL" +
		" AND (bound = '[]' OR EXISTS (SELECT 1 FROM json_each(bound) WHERE value = ?))) AND " + places + " ON CONFLICT DO NOTHING",
		Args: append([]any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member, string(domain.Placed), s.now(), s.Tenant, p.Run, p.Member}, s.as(l)...)})
	if _, err := s.DB.Exec(ctx, append(stmts, s.onMember(p)...)...); err != nil {
		return err
	}
	n, err := s.led(ctx, l)
	if err != nil {
		return err
	}
	held, err := s.placements(ctx, " WHERE p.tenant_id = ? AND (p.round = ? AND p.position = ? OR p.run_id = ?)", s.Tenant, p.Number.Round, p.Number.Position, p.Run)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(held, func(h domain.Placement) bool { return same(h, p) }) {
		return nil
	}
	if err := n.placing(); err != nil {
		return err
	}
	for _, h := range held {
		if h.Number.Round == p.Number.Round {
			return errors.Join(ErrWentBack, s.wentBack(ctx, l))
		}
	}
	if len(held) > 0 {
		return ErrPlaced
	}
	return ErrNotTaken
}

func (s *Store) wentBack(ctx context.Context, l Leader) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_leading SET went_back = 1 WHERE tenant_id = ? AND " + leads + ")",
		Args: append([]any{s.Tenant}, s.as(l)...)})
	return errors.Join(err, s.alarm(ctx, l.Member, "log_went_back"))
}

// WentBack marks that the leader itself found its log behind this copy. Only a new round ends this.
func (s *Store) WentBack(ctx context.Context, l Leader) error {
	if _, err := s.DB.Exec(ctx, s.fence(l)...); err != nil {
		return err
	}
	if _, err := s.led(ctx, l); err != nil {
		return err
	}
	return s.wentBack(ctx, l)
}

// Closed keeps that a placement ended or was lost, and gives which of the two stands: the first.
func (s *Store) Closed(ctx context.Context, l Leader, p domain.Placement) (stands domain.PlacementState, err error) {
	const of = " WHERE tenant_id = ? AND round = ? AND position = ? AND run_id = ? AND member_id = ?"
	number := []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member}
	if _, err := s.DB.Exec(ctx, append(s.fence(l), rq.Stmt{SQL: "UPDATE gleipnir_placements SET state = ?, ended_at = ?, contact_at = ?" + of + " AND state = ? AND " + leads + ")",
		Args: append(append(append([]any{string(p.State), s.now(), p.ContactAt}, number...), string(domain.Placed)), s.as(l)...)})...); err != nil {
		return "", err
	}
	if _, err := s.led(ctx, l); err != nil {
		return "", err
	}
	var state string
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT state FROM gleipnir_placements" + of, Args: number}, &state)
	if errs.Is(err, "not_found") {
		err = ErrNotPlaced
	}
	return domain.PlacementState(state), err
}

// Needs gives the run to the member that has it under this number, until it says that the run was made. It notes the
// moment: the member makes the run within ten minutes of it, or asks again.
func (s *Store) Needs(ctx context.Context, p domain.Placement) (domain.Run, error) {
	const open = " FROM gleipnir_placements p JOIN gleipnir_runs r ON r.id = p.run_id" +
		" WHERE p.tenant_id = ? AND p.round = ? AND p.position = ? AND p.run_id = ? AND p.member_id = ? AND p.state = ?" +
		" AND (r.bound = '[]' OR EXISTS (SELECT 1 FROM json_each(r.bound) WHERE value = p.member_id))"
	held := []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member, string(domain.Placed)}
	done, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_placements SET needs_at = ? WHERE tenant_id = ? AND round = ? AND position = ? AND EXISTS (SELECT 1" +
		open + " AND p.started_at IS NULL AND r.state = ? AND r.stop_asked_at IS NULL)",
		Args: append(append([]any{s.now(), s.Tenant, p.Number.Round, p.Number.Position}, held...), string(domain.Preparing))})
	if err != nil {
		return domain.Run{}, err
	}
	if done[0].RowsAffected == 1 {
		found, err := s.runs(ctx, rq.Weak, " WHERE tenant_id = ? AND id = ?", s.Tenant, p.Run)
		if err == nil && len(found) != 1 {
			err = ErrNotPlaced
		}
		if err != nil {
			return domain.Run{}, err
		}
		return found[0], nil
	}
	var started *int64
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT p.started_at" + open, Args: held}, &started)
	switch {
	case errs.Is(err, "not_found"):
		return domain.Run{}, ErrNotPlaced
	case err != nil:
		return domain.Run{}, err
	case started != nil:
		return domain.Run{}, ErrStarted
	}
	return domain.Run{}, ErrOver
}

// Started keeps that the member made the run that it was given. From then on nobody gets its needs.
func (s *Store) Started(ctx context.Context, p domain.Placement) error {
	const of = " WHERE tenant_id = ? AND round = ? AND position = ? AND run_id = ? AND member_id = ? AND needs_at IS NOT NULL"
	number := []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member}
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_placements SET started_at = COALESCE(started_at, ?)" + of, Args: append([]any{s.now()}, number...)}); err != nil {
		return err
	}
	var n int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_placements" + of, Args: number}, &n); err != nil {
		return err
	}
	if n == 0 {
		return ErrNotPlaced
	}
	return nil
}

// Holds answers nil if the member has the run under this number, fetched its needs, and the run has not ended.
func (s *Store) Holds(ctx context.Context, p domain.Placement) error {
	return s.holdsIn(ctx, p, "('placed')", ended)
}

func (s *Store) holdsIn(ctx context.Context, p domain.Placement, states, over string) error {
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_placements p JOIN gleipnir_runs r ON r.id = p.run_id" +
		" WHERE p.tenant_id = ? AND p.round = ? AND p.position = ? AND p.run_id = ? AND p.member_id = ? AND p.needs_at IS NOT NULL" +
		" AND p.state IN " + states + " AND r.state NOT IN " + over,
		Args: []any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member}}, &n)
	if err == nil && n == 0 {
		err = ErrNotPlaced
	}
	return err
}

// Held is what a leader has in its log, for a database that was put back.
type Held struct {
	// Runs were taken in and are not placed. Ended are those that ended in the last 24 hours.
	Runs, Ended []string
	Open        []domain.Placement
	// Since is the moment from which the log is whole.
	Since int64
}

// Restored brings a database that was put back up to what the leader holds. Whatever it knows nothing of may have run
// already, so it ends such a run. It gives the runs that this database does not know, and the count to go on from. A call for
// another life than the one that stands changes nothing.
func (s *Store) Restored(ctx context.Context, l Leader, life Restore, h Held) (unknown []string, now Count, err error) {
	// What the leader counted belongs to the life that ends here, and begins no other restore.
	l.Seen = Count{}
	if _, err := s.DB.Exec(ctx, s.fence(l)...); err != nil {
		return nil, Count{}, err
	}
	n, err := s.led(ctx, l)
	if err != nil {
		return nil, Count{}, err
	}
	listed := map[string]bool{}
	for _, p := range h.Open {
		listed[p.Run] = true
	}
	for _, id := range h.Runs {
		listed[id] = true
	}
	if unknown, err = s.unknown(ctx, listed); err != nil {
		return nil, Count{}, err
	}
	if n.back == 0 && n.from != nil && n.count.Life == string(life) {
		if err := s.bringUp(ctx, l, n, h, listed, unknown); err != nil {
			return nil, Count{}, err
		}
		if n, err = s.led(ctx, l); err != nil {
			return nil, Count{}, err
		}
	}
	return unknown, n.count, n.placing()
}

func (s *Store) bringUp(ctx context.Context, l Leader, n leading, h Held, listed map[string]bool, unknown []string) error {
	// Every write below holds only in the life that ends, so that a call that is late, or comes twice, changes nothing.
	const still = leads + " AND restored_from IS NOT NULL AND life = ?)"
	stands := append(s.as(l), n.count.Life)
	placed, err := s.placements(ctx, " WHERE p.tenant_id = ? AND p.state = ?", s.Tenant, string(domain.Placed))
	if err != nil {
		return err
	}
	has := map[string]bool{}
	for _, p := range placed {
		has[p.Run] = true
	}
	now := s.now()
	// The statements for one run stay in one write.
	var groups [][]rq.Stmt
	for _, p := range h.Open {
		if slices.Contains(unknown, p.Run) {
			continue
		}
		groups = append(groups, append([]rq.Stmt{{SQL: "INSERT INTO gleipnir_placements (tenant_id, round, position, run_id, member_id, state, placed_at)" +
			" SELECT ?, ?, ?, ?, ?, ?, ? WHERE " + still + " ON CONFLICT DO NOTHING",
			Args: append([]any{s.Tenant, p.Number.Round, p.Number.Position, p.Run, p.Member, string(domain.Placed), now}, stands...)}}, s.onMember(p)...))
	}
	for _, id := range h.Runs {
		groups = append(groups, []rq.Stmt{{SQL: "UPDATE gleipnir_runs SET taken_by = '', taken_at = ? WHERE tenant_id = ? AND id = ? AND taken_by IS NULL AND " + still,
			Args: append([]any{now, s.Tenant, id}, stands...)}})
	}
	// Behind this moment neither the log nor its list of ended runs says anything.
	old := *n.from < max(h.Since, now-endsKnown.Milliseconds())
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, created_at FROM gleipnir_runs WHERE tenant_id = ? AND state IN " + live + " AND " + ofClusters,
		Args: []any{s.Tenant}})
	if err != nil {
		return err
	}
	over := map[string]bool{}
	for _, id := range h.Ended {
		over[id] = true
	}
	for rows.Next() {
		var id string
		var created int64
		if err := rows.Scan(&id, &created); err != nil {
			return err
		}
		if !listed[id] && (over[id] || has[id] || old && created <= *n.at) {
			groups = append(groups, s.endUnknown(id, still, stands))
		}
	}
	for part := range slices.Chunk(groups, 100) {
		if _, err := s.DB.Exec(ctx, slices.Concat(part...)...); err != nil {
			return err
		}
	}
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_leading SET restored_from = NULL, restored_at = NULL, life = ?, takes = 0, last_take = ''" +
		" WHERE tenant_id = ? AND " + still, Args: append([]any{ids.New("lif"), s.Tenant}, stands...)})
	return err
}

// unknown gives those of the runs that are in no row.
func (s *Store) unknown(ctx context.Context, runs map[string]bool) ([]string, error) {
	all, err := json.Marshal(slices.AppendSeq([]string{}, maps.Keys(runs)))
	if err != nil {
		return nil, err
	}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT value FROM json_each(?) WHERE NOT EXISTS (SELECT 1 FROM gleipnir_runs WHERE tenant_id = ? AND id = value)",
		Args: []any{string(all), s.Tenant}})
	if err != nil {
		return nil, err
	}
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// endUnknown ends a run of a cluster of which nobody knows whether it ran, while the condition still holds. How much output a run
// has that was running is not known here: its last event has the position 0, which stands behind all others.
func (s *Store) endUnknown(id, still string, stands []any) []rq.Stmt {
	now, over, cause := s.now(), string(domain.Interrupted), domain.RestoredCause
	return []rq.Stmt{
		{SQL: "UPDATE gleipnir_runs SET marks = json_insert(marks, '$[#]', json_set(json(?), '$.position'," +
			" CASE state WHEN ? THEN 0 ELSE COALESCE(json_extract(marks, '$[#-1].position'), 0) + 1 END))," +
			" state = ?, cause = ?, updated_at = ?, ended_at = ?, key_values = NULL WHERE tenant_id = ? AND id = ? AND state IN " + live + " AND " + still,
			Args: append([]any{mark{At: now, State: over, Cause: &cause}.text(), string(domain.Running), over, cause, now, now, s.Tenant, id}, stands...)},
		{SQL: "UPDATE gleipnir_placements SET state = ?, ended_at = ? WHERE tenant_id = ? AND run_id = ? AND state = ? AND " + still,
			Args: append([]any{string(domain.PlacementLost), now, s.Tenant, id, string(domain.Placed)}, stands...)},
	}
}
