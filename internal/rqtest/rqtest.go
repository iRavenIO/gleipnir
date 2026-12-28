// Package rqtest is for tests only: a stand-in for rqlite over SQLite in memory, so that the statements of the store are
// tried without the development stack.
package rqtest

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	_ "github.com/ncruces/go-sqlite3/driver" // the driver sqlite3

	root "github.com/iRavenIO/gleipnir"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Server is the stand-in.
type Server struct {
	db    *sql.DB
	twice atomic.Bool
	down  atomic.Bool
	// Refused counts the requests that came while the stand-in was down.
	Refused atomic.Int64
	// Writes counts the writes that arrived.
	Writes atomic.Int64
}

// Twice makes every write arrive twice, as it does when the first answer is lost.
func (s *Server) Twice(on bool) { s.twice.Store(on) }

// Down makes every request fail.
func (s *Server) Down(on bool) { s.down.Store(on) }

// Open starts a stand-in that holds the tables of Gleipnir.
func Open(t testing.TB) (*rq.DB, *Server) {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1) // the database lives as long as its one connection
	t.Cleanup(func() { _ = db.Close() })
	names, err := fs.Glob(root.Migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		text, err := fs.ReadFile(root.Migrations, n)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(text)); err != nil {
			t.Fatalf("%s: %v", n, err)
		}
	}
	s := &Server{db: db}
	web := httptest.NewServer(s)
	t.Cleanup(web.Close)
	c, err := rq.Open(web.URL)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.down.Load() {
		s.Refused.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var stmts [][]any
	d := json.NewDecoder(r.Body)
	d.UseNumber()
	if err := d.Decode(&stmts); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	do := s.query
	if strings.HasPrefix(r.URL.Path, "/db/execute") {
		s.Writes.Add(1)
		do = s.execute
		if s.twice.Load() {
			_, _ = do(r.Context(), stmts)
		}
	}
	results, err := do(r.Context(), stmts)
	if err != nil {
		results = []any{map[string]any{"error": err.Error()}}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
}

func (s *Server) execute(ctx context.Context, stmts [][]any) ([]any, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	var out []any
	for _, st := range stmts {
		done, err := tx.ExecContext(ctx, st[0].(string), values(st[1:])...)
		if err != nil {
			return nil, err
		}
		n, err := done.RowsAffected()
		if err != nil {
			return nil, err
		}
		out = append(out, map[string]any{"rows_affected": n})
	}
	return out, tx.Commit()
}

func (s *Server) query(ctx context.Context, stmts [][]any) ([]any, error) {
	rows, err := s.db.QueryContext(ctx, stmts[0][0].(string), values(stmts[0][1:])...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	all := [][]any{}
	for rows.Next() {
		row, to := make([]any, len(names)), make([]any, len(names))
		for i := range row {
			to[i] = &row[i]
		}
		if err := rows.Scan(to...); err != nil {
			return nil, err
		}
		for i, v := range row {
			if b, ok := v.([]byte); ok {
				row[i] = base64.StdEncoding.EncodeToString(b)
			}
		}
		all = append(all, row)
	}
	return []any{map[string]any{"columns": names, "types": names, "values": all}}, rows.Err()
}

// values reads what package rq sends: a list of numbers is a blob.
func values(in []any) []any {
	out := make([]any, len(in))
	for i, v := range in {
		switch v := v.(type) {
		case json.Number:
			if n, err := v.Int64(); err == nil {
				out[i] = n
			} else {
				out[i], _ = v.Float64()
			}
		case []any:
			b := make([]byte, len(v))
			for j, x := range v {
				n, _ := x.(json.Number).Int64()
				b[j] = byte(n)
			}
			out[i] = b
		default:
			out[i] = v
		}
	}
	return out
}
