package domain

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func many(n int) string {
	lines := make([]string, n)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"name":"l%d","command":["a"]}`, i)
	}
	return `{"lines":[` + strings.Join(lines, ",") + `]}`
}

func outputs(names ...string) string {
	return `{"lines":[{"name":"a","command":["a"],"outputs":["` + strings.Join(names, `","`) + `"]}]}`
}

func TestReadPlan(t *testing.T) {
	got, err := ReadPlan([]byte(`{"lines":[{"name":"a-1_b","command":["run","x"],"outputs":["a.json","logs/end.json"]},{"name":"b","command":["run"]}]}`))
	require.NoError(t, err)
	require.Equal(t, []PlanLine{{"a-1_b", []string{"run", "x"}, []string{"a.json", "logs/end.json"}}, {"b", []string{"run"}, nil}}, got)
	_, err = ReadPlan([]byte(outputs(strings.Repeat("a/", 125) + "a")))
	require.NoError(t, err)
	got, err = ReadPlan([]byte(many(1000)))
	require.NoError(t, err)
	require.Len(t, got, 1000)
	for _, c := range [][2]string{
		{"plan_unreadable", ""}, {"plan_unreadable", "[]"}, {"plan_unreadable", many(1) + "x"}, {"plan_unreadable", `{"lines":[{"name":1}]}`},
		{"plan_unreadable", "{\"lines\":[{\"name\":\"a\",\"command\":[\"\xff\"]}]}"},
		{"plan_too_large", many(1) + strings.Repeat(" ", 1<<20)},
		{"plan_empty", `{"lines":[]}`}, {"plan_empty", `{}`},
		{"too_many_lines", many(1001)},
		{"unknown_field", `{"lines":[],"more":1}`}, {"unknown_field", `{"lines":[{"name":"a","command":["a"],"image":"b"}]}`},
		{"needs_unsupported", `{"lines":[{"name":"a","command":["a"],"needs":["b"]}]}`}, {"needs_unsupported", `{"lines":[{"name":"a","command":["a"],"needs":null}]}`},
		{"line_name", `{"lines":[{"name":"A","command":["a"]}]}`}, {"line_name", `{"lines":[{"command":["a"]}]}`},
		{"line_name", `{"lines":[{"name":"` + strings.Repeat("a", 65) + `","command":["a"]}]}`}, {"line_name", `{"lines":[{"name":"a\n","command":["a"]}]}`},
		{"line_twice", `{"lines":[{"name":"a","command":["a"]},{"name":"a","command":["b"]}]}`},
		{"line_command", `{"lines":[{"name":"a"}]}`}, {"line_command", `{"lines":[{"name":"a","command":[]}]}`},
		{"line_outputs", outputs("end.json")}, {"line_outputs", outputs("END.json/a")}, {"line_outputs", outputs("../a")}, {"line_outputs", outputs("patch")},
		{"line_outputs", outputs(strings.Repeat("a/", 126) + "a")}, {"line_outputs", outputs("a", "a")}, {"line_outputs", outputs(strings.Split("abcdefghijklmnopqrstu", "")...)},
	} {
		_, err := ReadPlan([]byte(c[1]))
		var broken *PlanError
		require.ErrorAs(t, err, &broken, c[1][:min(len(c[1]), 80)])
		require.Equal(t, c[0], broken.Rule)
		require.NotEmpty(t, planRules[c[0]])
	}
}

func TestSetRequest_Check(t *testing.T) {
	good := func() SetRequest {
		return SetRequest{Kind: "flow", Adapter: "a", Scenario: "every day", Limits: Limits{TimeSeconds: 1},
			Inputs: Inputs{Workspace: &Upload{1, strings.Repeat("0a", 32)}}}
	}
	require.Empty(t, good().Check())
	long := good()
	long.Scenario = strings.Repeat("ü", 200)
	require.Empty(t, long.Check())
	for want, change := range map[string][]func(*SetRequest){
		"kind":    {func(r *SetRequest) { r.Kind = "command" }},
		"adapter": {func(r *SetRequest) { r.Adapter = "" }},
		"scenario": {func(r *SetRequest) { r.Scenario = "" }, func(r *SetRequest) { r.Scenario = "--help" }, func(r *SetRequest) { r.Scenario = "a\x00" },
			func(r *SetRequest) { r.Scenario = strings.Repeat("a", 201) }},
		"level":                   {func(r *SetRequest) { r.Level = "isolated" }},
		"limits.time_seconds":     {func(r *SetRequest) { r.Limits.TimeSeconds = 0 }},
		"inputs.workspace":        {func(r *SetRequest) { r.Inputs.Workspace = nil }},
		"inputs.workspace.sha256": {func(r *SetRequest) { r.Inputs.Workspace.SHA256 = "" }},
	} {
		for i, f := range change {
			r := good()
			f(&r)
			require.Equal(t, want, r.Check(), "%s %d", want, i)
		}
	}
}
