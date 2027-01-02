package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/rq"
)

// KindCluster is the kind of a member that is a cluster.
const KindCluster = "cluster"

// Member is a row of gleipnir_members, for people to see. Only the signed changes say whether a cluster is confirmed.
type Member struct {
	members.Entry
	// ServeBelowBy is who set ServeBelow.
	ServeBelowBy     string
	Kind             string
	Measured, Stated []string
	// Images are the names that it told, or nil.
	Images    []string
	Protocol  int64
	Version   string
	LastCall  *int64
	CreatedAt int64
	// The rest is what the member said of itself in its last call, and the last thing it did that no honest one does.
	Free, Round, Term, ListVersion, LogHead *int64
	Checked, Alarm                          *string
	AlarmAt                                 *int64
	// NextKey is a public key that the member asks for, with the signature of the one it has, or nil.
	NextKey, NextKeySignature *string
}

// AddWord keeps the hash of a new word.
func (s *Store) AddWord(ctx context.Context, hash, by string, expires int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO gleipnir_member_words (hash, tenant_id, made_by, created_at, expires_at)" +
		" VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", Args: []any{hash, s.Tenant, by, s.now(), expires}})
	return err
}

// Join uses up a word and makes a pending member of it. It gives false when the word is unknown, used or too old.
func (s *Store) Join(ctx context.Context, word string, m Member, keyHash string) (bool, error) {
	pin, err := json.Marshal(m.CorePin)
	if err != nil {
		return false, err
	}
	now := s.now()
	if _, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "UPDATE gleipnir_member_words SET used_at = ?, member_id = ? WHERE hash = ? AND tenant_id = ? AND used_at IS NULL AND expires_at > ?",
			Args: []any{now, m.ID, word, s.Tenant, now}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_members (id, kind, name, state, address, vote, public_key, core_pin, tags_measured, tags_stated, tags_granted," +
			" protocol, version, key_hash, default_level, tenant_id, created_at, updated_at)" +
			" SELECT ?, ?, ?, ?, ?, 0, ?, ?, '[]', '[]', '[]', ?, ?, ?, ?, ?, ?, ? FROM gleipnir_member_words WHERE hash = ? AND member_id = ?" +
			" ON CONFLICT DO NOTHING",
			Args: []any{m.ID, KindCluster, m.ID, string(members.Pending), m.Address, m.PublicKey, string(pin), m.Protocol, m.Version, keyHash,
				domain.LevelNormal, s.Tenant, now, now, word, m.ID}},
	); err != nil {
		return false, err
	}
	made, err := s.members(ctx, " WHERE tenant_id = ? AND id = ?", s.Tenant, m.ID)
	return len(made) == 1, err
}

func (s *Store) members(ctx context.Context, sql string, args ...any) ([]Member, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, kind, state, address, vote, public_key, core_pin, tags_measured, tags_stated, tags_granted," +
		" protocol, version, last_call, created_at, free, round, term, list_version, log_head, checked, alarm, alarm_at, levels, serve_below, COALESCE(serve_below_by, ''), COALESCE(images, 'null'), next_key, next_key_signature FROM gleipnir_members" + sql, Args: args})
	if err != nil {
		return nil, err
	}
	var out []Member
	for rows.Next() {
		var m Member
		var state, pin, measured, stated, granted, levels, images string
		var vote int64
		if err := rows.Scan(&m.ID, &m.Kind, &state, &m.Address, &vote, &m.PublicKey, &pin, &measured, &stated, &granted,
			&m.Protocol, &m.Version, &m.LastCall, &m.CreatedAt,
			&m.Free, &m.Round, &m.Term, &m.ListVersion, &m.LogHead, &m.Checked, &m.Alarm, &m.AlarmAt, &levels, &m.ServeBelow, &m.ServeBelowBy, &images, &m.NextKey, &m.NextKeySignature); err != nil {
			return nil, err
		}
		m.State, m.Vote = members.State(state), vote == 1
		if err := errors.Join(json.Unmarshal([]byte(pin), &m.CorePin), json.Unmarshal([]byte(measured), &m.Measured),
			json.Unmarshal([]byte(stated), &m.Stated), json.Unmarshal([]byte(granted), &m.Tags), json.Unmarshal([]byte(levels), &m.Levels), json.Unmarshal([]byte(images), &m.Images)); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// Members lists all members, the oldest first.
func (s *Store) Members(ctx context.Context) ([]Member, error) {
	return s.members(ctx, " WHERE tenant_id = ? ORDER BY created_at, id", s.Tenant)
}

// Images gives the names of the images that a member told, or nil.
func (s *Store) Images(ctx context.Context, id string) (told []string, err error) {
	var images string
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(images, 'null') FROM gleipnir_members WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, id}}, &images); err != nil {
		return nil, err
	}
	return told, json.Unmarshal([]byte(images), &told)
}

// Checked gives what a member said of the last look at its place, or nothing.
func (s *Store) Checked(ctx context.Context, id string) (string, error) {
	var said string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(checked, '') FROM gleipnir_members WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, id}}, &said)
	return said, err
}

// ServeBelowBy gives the administrator who let a member serve runs at a lower level, or nothing.
func (s *Store) ServeBelowBy(ctx context.Context, id string) (string, error) {
	var by string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(serve_below_by, '') FROM gleipnir_members WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, id}}, &by)
	return by, err
}

// MemberByKey finds the member that has the key with this hash, or nil.
func (s *Store) MemberByKey(ctx context.Context, keyHash string) (*Member, error) {
	found, err := s.members(ctx, " WHERE tenant_id = ? AND key_hash = ?", s.Tenant, keyHash)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return &found[0], nil
}

// Said is what a member says of itself in a call.
type Said struct {
	Protocol int64
	// Members is the version of the list that it has.
	Members, Free, Round, Term, LogHead int64
	Tags                                []string
	// Images are the names of the images that it offers, or nil if it says nothing of them.
	Images []string
	// Check is the result of its own check, as JSON, or nothing.
	Check json.RawMessage
}

// Called notes a call of a member, and what it says of itself.
func (s *Store) Called(ctx context.Context, id string, m Said) error {
	tags, err := json.Marshal(append([]string{}, m.Tags...))
	if err != nil {
		return err
	}
	var images any
	if m.Images != nil {
		b, err := json.Marshal(m.Images)
		if err != nil {
			return err
		}
		images = string(b)
	}
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_members SET last_call = ?, protocol = ?, tags_measured = ?, checked = ?, free = ?, round = ?," +
		" term = ?, list_version = ?, log_head = ?, images = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{s.now(), m.Protocol, string(tags), orNull(string(m.Check)), m.Free, m.Round, m.Term, m.Members, m.LogHead, images, s.Tenant, id}})
	return err
}

// Changes lists the signed changes behind a version, and gives the version of the newest.
func (s *Store) Changes(ctx context.Context, after int64) ([]members.Signed, int64, error) {
	var newest int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(MAX(version), 0) FROM gleipnir_member_changes WHERE tenant_id = ?",
		Args: []any{s.Tenant}}, &newest); err != nil {
		return nil, 0, err
	}
	if newest <= after {
		return nil, newest, nil
	}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT change, key, signature FROM gleipnir_member_changes WHERE tenant_id = ? AND version > ?" +
		" ORDER BY version", Args: []any{s.Tenant, after}})
	if err != nil {
		return nil, 0, err
	}
	var out []members.Signed
	for rows.Next() {
		var c members.Signed
		if err := rows.Scan(&c.Change, &c.Key, &c.Signature); err != nil {
			return nil, 0, err
		}
		out = append(out, c)
	}
	return out, newest, nil
}

// AddChange keeps a signed change that makes the version of l, and copies its entries into the rows. It gives false when
// another change came first.
func (s *Store) AddChange(ctx context.Context, c members.Signed, by string, l members.List) (bool, error) {
	now := s.now()
	stmts := []rq.Stmt{{SQL: "INSERT INTO gleipnir_member_changes (tenant_id, version, change, key, signature, made_by, created_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ? WHERE (SELECT COALESCE(MAX(version), 0) FROM gleipnir_member_changes WHERE tenant_id = ?) = ? ON CONFLICT DO NOTHING",
		Args: []any{s.Tenant, l.Version, c.Change, c.Key, c.Signature, by, now, s.Tenant, l.Version - 1}}}
	const newest = " AND (SELECT signature FROM gleipnir_member_changes WHERE tenant_id = ? ORDER BY version DESC LIMIT 1) = ?"
	for _, e := range l.Members {
		tags, err := json.Marshal(append([]string{}, e.Tags...))
		if err != nil {
			return false, err
		}
		levels, err := json.Marshal(e.Offers())
		if err != nil {
			return false, err
		}
		vote := 0
		if e.Vote {
			vote = 1
		}
		stmts = append(stmts, rq.Stmt{SQL: "UPDATE gleipnir_members SET next_key = NULLIF(next_key, ?), next_key_signature = CASE WHEN next_key = ? THEN NULL ELSE next_key_signature END," +
			" public_key = ?, state = ?, address = ?, vote = ?, tags_granted = ?, levels = ?, updated_at = ?," +
			" serve_below_by = CASE WHEN ? = '' THEN NULL WHEN serve_below = ? THEN serve_below_by ELSE ? END, serve_below = ?" +
			" WHERE tenant_id = ? AND id = ?" + newest,
			Args: []any{e.PublicKey, e.PublicKey, e.PublicKey, string(e.State), e.Address, vote, string(tags), string(levels), now, e.ServeBelow, e.ServeBelow, by, e.ServeBelow, s.Tenant, e.ID, s.Tenant, c.Signature}})
	}
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return false, err
	}
	var was string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT signature FROM gleipnir_member_changes WHERE tenant_id = ? AND version = ?",
		Args: []any{s.Tenant, l.Version}}, &was)
	return err == nil && was == c.Signature, err
}

// Watch tells the log, until ctx ends, when the stored changes do not hold or when a row says more of a cluster than an
// administrator signed. Nothing is given to such a member in either case, since nobody believes the row.
func Watch(ctx context.Context, s *Store, d *members.Directory, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for ctx.Err() == nil {
		n, err := Unsigned(ctx, s, d)
		switch {
		case ctx.Err() != nil:
		case errors.Is(err, members.ErrWentBack):
			logx.Event(ctx, "members.went_back")
		case err != nil:
			logx.Event(ctx, "members.not_checked", logx.ErrorKind("members"))
		case n > 0:
			logx.Event(ctx, "members.not_signed", logx.Count(n))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

// Unsigned counts the rows of clusters that say something else than the signed changes.
func Unsigned(ctx context.Context, s *Store, d *members.Directory) (int, error) {
	rows, err := s.Members(ctx)
	if err != nil {
		return 0, err
	}
	list, err := d.List(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, m := range rows {
		if m.Kind != KindCluster {
			continue
		}
		e, there := list.Members[m.ID]
		switch {
		case !there && m.State != members.Pending, there && (e.State != m.State || e.Vote != m.Vote || e.PublicKey != m.PublicKey):
			n++
		}
	}
	return n, nil
}
