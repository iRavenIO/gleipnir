//go:build integration && fakeplace

package app

import (
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

type takenIn struct {
	Seen string
	Runs []struct{ ID string }
}

// Two stand-in leaders take 1,000 runs at once, with the real API and the real database.
func TestTake_TwoLeadersAThousandRuns(t *testing.T) {
	c := startClusters(t)
	id, key, fingerprint := c.join()
	c.command("confirm", id, "--fingerprint", fingerprint)
	first := c.send(c.issuer.Token(t, map[string]any{"role": "admin", "sub": ids.New("usr")}),
		`{"kind":"command","image":"standard","command":["true"],"place":"`+id+`"}`)
	_, err := c.db.Exec(t.Context(), rq.Stmt{SQL: "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 999)" +
		" INSERT INTO gleipnir_runs (id, owner, kind, level, image, command, limits, inputs, outputs, place, state, idempotency_key, request_hash," +
		" tenant_id, created_at, updated_at, bound) SELECT printf('run_%026d', i), owner, kind, level, image, command, limits, inputs, outputs, place," +
		" state, 'copy' || i, request_hash, tenant_id, created_at + i, updated_at, bound FROM gleipnir_runs, n WHERE id = ?", Args: []any{first}})
	require.NoError(t, err)

	var mu sync.Mutex
	given := map[string]int64{}
	late := 0
	higher := false
	var wait sync.WaitGroup
	failed := make(chan error, 2)
	for _, term := range []int64{1, 2} {
		wait.Go(func() {
			for {
				mu.Lock()
				passed := higher
				mu.Unlock()
				var out takenIn
				status, err := c.asMember(key, "POST", "take", map[string]any{"protocol": 1, "round": 1, "term": term, "want": 20}, &out)
				if err != nil {
					failed <- err
					return
				}
				if status == http.StatusConflict && term == 1 {
					return
				}
				if status != 200 {
					failed <- fmt.Errorf("term %d: status %d", term, status)
					return
				}
				mu.Lock()
				if term == 2 {
					higher = true
				} else if passed {
					late += len(out.Runs)
				}
				for _, r := range out.Runs {
					if was, there := given[r.ID]; there {
						failed <- fmt.Errorf("%s was given to term %d and to term %d", r.ID, was, term)
						mu.Unlock()
						return
					}
					given[r.ID] = term
				}
				mu.Unlock()
				if len(out.Runs) == 0 && term == 2 {
					return
				}
			}
		})
	}
	wait.Wait()
	close(failed)
	for err := range failed {
		require.NoError(t, err)
	}
	// A call that was refused after it wrote may have taken runs. The leader asks for them.
	var open takenIn
	status, err := c.asMember(key, "POST", "take", map[string]any{"protocol": 1, "round": 1, "term": 2, "open": true}, &open)
	require.NoError(t, err)
	require.Equal(t, 200, status)
	require.Len(t, open.Runs, 1000)
	for _, r := range open.Runs {
		delete(given, r.ID)
	}
	require.Empty(t, given)
	require.Zero(t, late, "the lower term got runs after the higher one was seen")
	status, err = c.asMember(key, "POST", "take", map[string]any{"protocol": 1, "round": 1, "term": 1, "want": 1}, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, status)

	// One of them goes all the way to its member.
	number := map[string]any{"protocol": 1, "round": 1, "term": 2, "run": first, "member": id, "number": "1.1", "state": "placed"}
	for range 2 {
		status, err = c.asMember(key, "POST", "placed", number, nil)
		require.NoError(t, err)
		require.Equal(t, 200, status)
	}
	var needs struct {
		ID      string
		Command []string
	}
	status, err = c.asMember(key, "GET", "runs/"+first+"/1.1/needs", nil, &needs)
	require.NoError(t, err)
	require.Equal(t, 200, status)
	require.Equal(t, first, needs.ID)
	require.False(t, slices.Contains(needs.Command, ""))
	status, err = c.asMember(key, "POST", "runs/"+first+"/1.1/started", nil, nil)
	require.NoError(t, err)
	require.Equal(t, 200, status)
	status, err = c.asMember(key, "GET", "runs/"+first+"/1.1/needs", nil, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, status)
}
