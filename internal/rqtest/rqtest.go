// Package rqtest is for tests only: a stand-in for rqlite over SQLite in memory, so that the statements of the store are
// tried without the development stack. With GLEIPNIR_TEST_RQLITE set, a program built with the tag integration passes every statement on
// to the rqlite of the development stack instead, so that the same tests show the same there.
package rqtest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	_ "github.com/ncruces/go-sqlite3/driver" // the driver sqlite3

	root "github.com/iRavenIO/gleipnir"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Server is the stand-in.
type Server struct {
	db *sql.DB
	// nodes are those of the real rqlite, asked in turn, or none.
	nodes []string
	turn  atomic.Int64
	twice atomic.Bool
	// late gets a copy of the next write.
	late atomic.Pointer[func(*http.Request)]
	down atomic.Bool
	// Refused counts the requests that came while the stand-in was down.
	Refused atomic.Int64
	// Writes counts the writes that arrived.
	Writes atomic.Int64
}

// Twice makes every write arrive twice, as it does when the first answer is lost.
func (s *Server) Twice(on bool) { s.twice.Store(on) }

// Down makes every request fail.
func (s *Server) Down(on bool) { s.down.Store(on) }

// real prepares the rqlite of the development stack, in a program built for that.
var real func(testing.TB) []string

// Open starts a stand-in that holds the tables of Gleipnir.
func Open(t testing.TB) (*rq.DB, *Server) {
	t.Helper()
	if os.Getenv("GLEIPNIR_TEST_RQLITE") != "" {
		if real == nil {
			t.Fatal("GLEIPNIR_TEST_RQLITE needs the tag integration")
		}
		return serve(t, &Server{nodes: real(t)})
	}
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
	return serve(t, &Server{db: db})
}

func serve(t testing.TB, s *Server) (*rq.DB, *Server) {
	t.Helper()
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
	if strings.HasPrefix(r.URL.Path, "/db/execute") {
		if keep := s.late.Swap(nil); keep != nil {
			(*keep)(r)
		}
	}
	if len(s.nodes) > 0 {
		s.pass(w, r)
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

// pass sends a request on to the real rqlite.
func (s *Server) pass(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	times := 1
	if strings.HasPrefix(r.URL.Path, "/db/execute") {
		s.Writes.Add(1)
		if s.twice.Load() {
			times = 2
		}
	}
	for i := range times {
		node := s.nodes[int(s.turn.Add(1))%len(s.nodes)]
		on, err := http.NewRequestWithContext(r.Context(), r.Method, node+r.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		on.Header = r.Header.Clone()
		res, err := http.DefaultClient.Do(on)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if i == times-1 {
			w.Header().Set("Content-Type", res.Header.Get("Content-Type"))
			w.WriteHeader(res.StatusCode)
			_, _ = io.Copy(w, res.Body)
		}
		_ = res.Body.Close()
	}
}

// Late keeps a copy of the next write. The function that it gives lets the copy arrive too.
func (s *Server) Late() (arrive func()) {
	var again *http.Request
	keep := func(r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		again = r.Clone(context.Background())
		again.Body = io.NopCloser(bytes.NewReader(body))
	}
	s.late.Store(&keep)
	return func() { s.ServeHTTP(httptest.NewRecorder(), again) }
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
