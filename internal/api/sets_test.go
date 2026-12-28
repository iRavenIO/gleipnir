package api

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	setsPath = "/gleipnir/v1/sets"
	flow     = `{"kind":"flow","adapter":"tool","scenario":"all","inputs":{"workspace":{"bytes":4,"sha256":"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"}}}`
)

func TestSets(t *testing.T) {
	apitest.Fields(t, "POST", setsPath, domain.SetRequest{})
	b := open(t)
	me, other := b.admin(), b.admin()
	b.refused("no_place", 503, me, "POST", setsPath, "a", flow)
	b.place()
	e := b.refused("invalid_request", 400, me, "POST", setsPath, "a", flow)
	require.Equal(t, map[string]any{"field": "adapter"}, e["details"], "the place offers none yet")
	require.NoError(t, b.store.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test", DefaultLevel: "normal", Adapters: []string{"tool"}}))

	status, first := b.call(me, "POST", setsPath, "a", flow)
	require.Equal(t, 201, status, first)
	require.Equal(t, "planning", first["state"])
	require.Equal(t, "normal", first["level"])
	require.Equal(t, map[string]any{"state": "waiting", "cause": nil, "run": nil}, first["plan"])
	require.Empty(t, first["lines"])
	status, again := b.call(me, "POST", setsPath, "a", flow)
	require.Equal(t, 201, status)
	require.Equal(t, first, again)
	b.refused("idempotency_conflict", 409, me, "POST", setsPath, "a", strings.Replace(flow, "all", "one", 1))
	b.refused("invalid_request", 400, me, "POST", setsPath, "", flow)
	b.refused("invalid_request", 400, me, "POST", setsPath, "b", strings.Replace(flow, `"all"`, `"-x"`, 1))

	at := setsPath + "/" + first["id"].(string)
	put := at + "/inputs/workspace?position="
	for _, route := range [][2]string{{"GET", at}, {"POST", at + "/stop"}, {"GET", at + "/inputs/workspace"}, {"PUT", put + "0"}} {
		b.refused("not_found", 404, other, route[0], route[1], "", "ab")
		b.refused("forbidden", 403, b.issuer.Token(t, nil), route[0], route[1], "", "ab")
	}
	b.refused("not_found", 404, me, "GET", setsPath+"/"+ids.New("set"), "", "")
	// The id of a run is none of a set, and the other way round.
	b.refused("not_found", 404, me, "GET", runs+"/"+first["id"].(string), "", "")
	b.refused("not_found", 404, me, "GET", at+"/inputs/other", "", "")

	for _, part := range [][2]string{{"0", "ab"}, {"0", "ab"}, {"2", "cd"}} {
		status, out := b.call(me, "PUT", put+part[0], "", part[1])
		require.Equal(t, 200, status, out)
	}
	_, out := b.call(me, "GET", at+"/inputs/workspace", "", "")
	require.Equal(t, map[string]any{"bytes": 4.0, "declared_bytes": 4.0}, out)
	for _, k := range b.files.Keys() {
		require.True(t, strings.HasPrefix(k, "sets/"+first["id"].(string)+"/inputs/workspace/"), k)
	}

	require.NoError(t, b.store.AddLines(t.Context(), first["id"].(string), []domain.PlanLine{{Name: "a", Command: []string{"x"}}}))
	for range 2 {
		status, out = b.call(me, "POST", at+"/stop", "", "")
		require.Equal(t, 200, status)
		require.Equal(t, []any{map[string]any{"name": "a", "state": "waiting", "cause": nil, "run": nil}}, out["lines"])
	}
}
