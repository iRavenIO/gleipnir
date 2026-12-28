//go:build integration

package rqtest

import (
	"context"
	"strings"
	"testing"

	root "github.com/iRavenIO/gleipnir"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func init() { real = openReal }

// openReal gives the nodes of the development stack, with the tables of Gleipnir for one test. It refuses a database that has some.
func openReal(t testing.TB) (nodes []string) {
	t.Helper()
	stack := testkit.Stack(t.(*testing.T))
	db := stack.DB()
	tables := func() (out []string) {
		rows, err := db.Query(context.Background(), rq.Strong, rq.Stmt{SQL: `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gleipnir\_%' ESCAPE '\'`})
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatal(err)
			}
			out = append(out, name)
		}
		return out
	}
	if found := tables(); len(found) > 0 {
		t.Fatalf("the stack already holds %d tables of Gleipnir", len(found))
	}
	t.Cleanup(func() {
		for _, name := range tables() {
			if _, err := db.Exec(context.Background(), rq.Stmt{SQL: "DROP TABLE IF EXISTS " + name}); err != nil {
				t.Error(err)
			}
		}
	})
	if _, err := migrate.RQLite(t.Context(), db, "gleipnir", root.Migrations); err != nil {
		t.Fatal(err)
	}
	t.Log("on the real rqlite")
	return strings.Split(stack.Var("ODIN_ODIN_DB_URL"), ",")
}
