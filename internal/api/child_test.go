package api

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/ids"
)

const short = `{"kind":"command","image":"standard","command":["true"]}`

// began makes a run of a person whose command runs, and gives its id and its own credential.
func (b *bench) began(user, key, body string) (id, credential string) {
	b.t.Helper()
	status, out := b.call(b.issuer.Token(b.t, map[string]any{"role": "admin", "sub": user}), "POST", runs, key, body)
	require.Equal(b.t, 201, status, out)
	id = out["id"].(string)
	storetest.GoOn(b.t, b.store, "test", id, domain.Preparing, domain.Starting, domain.Running)
	return id, b.issuer.Run(b.t, user, id, nil, MayCreate, MayRead, MayControl)
}

// lists reads a list until it has n runs: a node of the database may be a moment behind.
func (b *bench) lists(token, path string, n int) (out []any) {
	b.t.Helper()
	require.Eventually(b.t, func() bool {
		_, list := b.call(token, "GET", path, "", "")
		out, _ = list["runs"].([]any)
		return len(out) == n
	}, 5*time.Second, 20*time.Millisecond)
	return out
}

func TestChild_BelongsToItsParent(t *testing.T) {
	b := open(t)
	b.place()
	me := ids.New("usr")
	parent, run := b.began(me, "a", hi)
	other, otherRun := b.began(me, "b", hi)

	status, child := b.call(run, "POST", runs, "a", short)
	require.Equal(t, 201, status, child)
	require.Equal(t, parent, child["parent"])
	require.Equal(t, me, child["owner"])
	require.Equal(t, map[string]any{"time_seconds": 60.0}, child["limits"], "what the parent has left")
	// Each run has keys of its own.
	_, second := b.call(otherRun, "POST", runs, "a", short)
	require.NotEqual(t, child["id"], second["id"])
	require.Equal(t, other, second["parent"])

	// A repeat gives the same run, also when the parent has less time by now.
	b.clock.Add(20 * time.Second)
	_, again := b.call(run, "POST", runs, "a", short)
	require.Equal(t, child["id"], again["id"])

	id := child["id"].(string)
	for _, path := range []string{"", "/events"} {
		status, _ = b.call(run, "GET", runs+"/"+id+path, "", "")
		require.Equal(t, 200, status)
		b.refused("not_found", 404, otherRun, "GET", runs+"/"+id+path, "", "")
	}
	b.refused("not_found", 404, run, "POST", runs+"/"+other+"/stop", "", "")
	owner := b.issuer.Token(t, map[string]any{"role": "admin", "sub": me})
	for token, path := range map[string]string{run: runs, owner: runs + "?parent=" + parent} {
		list := b.lists(token, path, 1)
		require.Equal(t, id, list[0].(map[string]any)["id"])
	}
	b.refused("invalid_request", 400, run, "GET", runs+"?parent="+other, "", "")
	b.refused("invalid_request", 400, owner, "GET", runs+"?parent=x", "", "")
	b.lists(owner, runs, 4)
}

func TestChild_NeverWiderAndOneDeep(t *testing.T) {
	b := open(t)
	b.place()
	me := ids.New("usr")
	_, run := b.began(me, "a", hi)
	b.clock.Add(20 * time.Second)
	e := b.refused("wider_than_parent", 403, run, "POST", runs, "1", strings.Replace(hi, "60", "41", 1))
	require.Equal(t, map[string]any{"field": "limits.time_seconds"}, e["details"])
	status, child := b.call(run, "POST", runs, "2", strings.Replace(hi, "60", "40", 1))
	require.Equal(t, 201, status, child)

	id := child["id"].(string)
	b.refused("run_depth", 409, b.issuer.Run(t, me, id, nil, MayCreate), "POST", runs, "1", short)
	b.refused("forbidden", 403, b.issuer.Run(t, me, ids.New("run"), nil, MayCreate), "POST", runs, "1", short)
	b.refused("forbidden", 403, b.issuer.Run(t, ids.New("usr"), id, nil, MayCreate), "POST", runs, "1", short)
	b.refused("forbidden", 403, b.issuer.Run(t, me, id, nil, MayRead), "POST", runs, "1", short)
	b.refused("forbidden", 403, b.issuer.Run(t, me, id, nil, MayManage), "GET", "/gleipnir/v1/members", "", "")
	b.clock.Add(40 * time.Second)
	b.refused("parent_ended", 409, run, "POST", runs, "3", short)
}

func TestStop_TakesTheChildrenFirst(t *testing.T) {
	b := open(t)
	b.place()
	me := ids.New("usr")
	parent, run := b.began(me, "a", hi)
	var children []string
	for _, key := range []string{"1", "2", "3"} {
		_, child := b.call(run, "POST", runs, key, short)
		children = append(children, child["id"].(string))
	}
	owner := b.issuer.Token(t, map[string]any{"role": "admin", "sub": me})
	status, _ := b.call(owner, "POST", runs+"/"+parent+"/stop", "", "")
	require.Equal(t, 200, status)
	for _, id := range children {
		_, child := b.call(owner, "GET", runs+"/"+id, "", "")
		require.Equal(t, "interrupted", child["state"])
		require.Equal(t, domain.ParentCause, child["cause"])
	}
	b.refused("parent_ended", 409, run, "POST", runs, "4", short)
}
