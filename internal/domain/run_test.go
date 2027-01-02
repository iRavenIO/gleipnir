package domain

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The moves, written out here and not read from the code.
func TestAllowed_OnlyTheseMoves(t *testing.T) {
	want := map[State][]State{
		Queued:    {Preparing, Interrupted},
		Preparing: {Waiting, Starting, Failed, Interrupted},
		Waiting:   {Starting, Failed, Interrupted},
		Starting:  {Running, Failed, Interrupted},
		Running:   {Ending, Failed},
		Ending:    {Completed, Failed, Interrupted},
	}
	all := []State{Queued, Preparing, Waiting, Starting, Running, Ending, Completed, Failed, Interrupted, "cut_off"}
	for _, from := range all {
		var got []State
		for _, to := range all {
			if Allowed(from, to) {
				got = append(got, to)
			}
		}
		require.ElementsMatch(t, want[from], got, from)
	}
}

func TestRequest_Check(t *testing.T) {
	digest := strings.Repeat("0a", 32)
	good := func() Request {
		return Request{Kind: "command", Level: "normal", Image: "standard", Command: []string{"true"}, Limits: Limits{TimeSeconds: 1},
			Inputs: Inputs{Workspace: &Upload{3 << 30, digest}}, Outputs: []string{"a/report.json", "b"}}
	}
	require.Empty(t, good().Check(false))
	for want, change := range map[string][]func(*Request){
		"kind":  {func(r *Request) { r.Kind = "" }, func(r *Request) { r.Kind = "agent" }},
		"level": {func(r *Request) { r.Level = "other" }},
		"image": {func(r *Request) { r.Image = "" }, func(r *Request) { r.Image = "example.org/a:latest" }},
		"command": {func(r *Request) { r.Command = nil }, func(r *Request) { r.Command = []string{""} },
			func(r *Request) { r.Command = []string{"a\x00"} }, func(r *Request) { r.Command = make([]string, 1001); r.Command[0] = "a" },
			func(r *Request) { r.Command = []string{strings.Repeat("a", 128<<10+1)} }},
		"limits.time_seconds": {func(r *Request) { r.Limits.TimeSeconds = 0 }, func(r *Request) { r.Limits.TimeSeconds = 86401 }},
		"outputs": {func(r *Request) { r.Outputs = []string{"../a"} }, func(r *Request) { r.Outputs = []string{"/a"} }, func(r *Request) { r.Outputs = []string{""} },
			func(r *Request) { r.Outputs = []string{"a", "a"} }, func(r *Request) { r.Outputs = []string{"patch"} },
			func(r *Request) {
				for i := range 101 {
					r.Outputs = append(r.Outputs, strconv.Itoa(i))
				}
			}},
		"inputs.workspace.bytes": {func(r *Request) { r.Inputs.Workspace = &Upload{0, digest} }, func(r *Request) { r.Inputs.Workspace = &Upload{3<<30 + 1, digest} }},
		"inputs.workspace.sha256": {func(r *Request) { r.Inputs.Workspace = &Upload{1, "a"} },
			func(r *Request) { r.Inputs.Workspace = &Upload{1, strings.ToUpper(digest)} }},
	} {
		for i, f := range change {
			r := good()
			f(&r)
			require.Equal(t, want, r.Check(false), "%s %d", want, i)
		}
	}
}
