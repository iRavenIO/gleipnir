package api

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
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
	for _, route := range [][2]string{{"GET", at}, {"POST", at + "/stop"}, {"GET", at + "/inputs/workspace"}, {"GET", at + "/report"}, {"PUT", put + "0"}} {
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

	b.refused("not_found", 404, me, "GET", at+"/report", "", "")
	require.NoError(t, b.store.AddLines(t.Context(), first["id"].(string), []domain.PlanLine{{Name: "a", Command: []string{"x"}}}))
	for range 2 {
		status, out = b.call(me, "POST", at+"/stop", "", "")
		require.Equal(t, 200, status)
		require.Equal(t, []any{map[string]any{"name": "a", "state": "waiting", "cause": nil, "run": nil}}, out["lines"])
	}
}

// The report and the results of the lines are there until thirty days after the end of the set, however long ago they ended.
func TestSetReport(t *testing.T) {
	setReport(t, domain.LineCompleted)
}

// The run of the report was stopped, or failed, when its file was there: nobody knows whether it is whole.
func TestSetReport_OfARunThatDidNotEndWell_IsNone(t *testing.T) {
	setReport(t, domain.LineInterrupted)
	setReport(t, domain.LineFailed)
}

func setReport(t *testing.T, end domain.LineState) {
	t.Helper()
	b := open(t)
	b.place()
	ctx := t.Context()
	user := ids.New("usr")
	token := func() string { return b.issuer.Token(t, map[string]any{"role": "admin", "sub": user}) }
	at, err := b.store.Place(ctx, "")
	require.NoError(t, err)
	set := domain.Set{ID: ids.New("set"), Owner: user, Kind: "flow", Adapter: "tool", Scenario: "all", Level: "normal", Place: at.ID,
		Limits: domain.Limits{TimeSeconds: 1}, Inputs: domain.Inputs{Workspace: &domain.Upload{Bytes: 1, SHA256: strings.Repeat("a", 64)}}}
	_, err = b.store.CreateSet(ctx, set, "a", "")
	require.NoError(t, err)
	sum := strings.Repeat("a", 96)
	runOf := func(number int, name, text string, end domain.LineState) domain.Run {
		require.NoError(t, b.store.Admit(ctx, set.ID, number))
		r, err := b.store.LineRun(ctx, set, domain.Line{Number: number, Name: name})
		require.NoError(t, err)
		b.goOn(r.ID, domain.Preparing, domain.Starting, domain.Running, domain.Ending)
		require.NoError(t, b.files.Put(ctx, files.Result(files.OfRun(r), 1), strings.NewReader(text), int64(len(text))))
		require.NoError(t, b.store.KeepResult(ctx, storetest.On(t, b.store, "test", r.ID), []domain.ResultPart{{Name: "patch", SHA384: sum},
			{Number: 1, Name: r.Outputs[0], Bytes: int64(len(text)), SHA384: sum}}))
		b.goOnFrom(r.ID, domain.Ending, 6, domain.Completed)
		require.NoError(t, b.store.EndLine(ctx, set.ID, number, domain.LineRunning, end, ""))
		return r
	}
	require.NoError(t, b.store.AddLines(ctx, set.ID, []domain.PlanLine{{Name: "a", Command: []string{"x"}, Outputs: []string{"out"}}}))
	runOf(0, "", "{}", domain.LineCompleted)
	require.NoError(t, b.store.BeginLines(ctx, set.ID))
	line := runOf(1, "a", "line", domain.LineCompleted)
	b.clock.Add(domain.KeepFiles + time.Minute)
	require.NoError(t, b.store.BeginReport(ctx, set.ID))
	path := setsPath + "/" + set.ID
	_, out := b.call(token(), "GET", path, "", "")
	require.Equal(t, "reporting", out["state"])
	require.Nil(t, out["report"])
	runOf(domain.ReportLine, "", `{"all":1}`, end)
	require.NoError(t, b.store.EndSet(ctx, set.ID, domain.SetReporting, domain.SetCompleted, "An end."))

	_, out = b.call(token(), "GET", path, "", "")
	if end != domain.LineCompleted {
		require.Nil(t, out["report"])
		b.refused("not_found", 404, token(), "GET", path+"/report", "", "")
		return
	}
	require.Equal(t, map[string]any{"bytes": 9.0, "sha384": sum}, out["report"])
	require.Len(t, out["lines"], 1)
	res, text := b.bytes(token(), path+"/report")
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, `{"all":1}`, text)
	require.Equal(t, "attachment", res.Header.Get("Content-Disposition"))
	of := runs + "/" + line.ID + "/result/out"
	_, text = b.bytes(token(), of)
	require.Equal(t, "line", text)
	b.clock.Add(domain.KeepFiles + time.Minute)
	b.refused("result_removed", 410, token(), "GET", path+"/report", "", "")
	b.refused("result_removed", 410, token(), "GET", of, "", "")
}
