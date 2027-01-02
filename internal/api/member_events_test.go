package api

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func wrote(stream, text string) fields {
	return fields{"at": 1, "type": "output", "stream": stream, "data": base64.StdEncoding.EncodeToString([]byte(text))}
}

// tellOutput brings a batch and gives what the answer says of each run.
func (m *controller) tellOutput(runs ...fields) ([]keptOutput, string) {
	m.c.t.Helper()
	var out struct{ Runs []keptOutput }
	code := m.ask("POST", "events", fields{"runs": runs}, &out)
	return out.Runs, code
}

// shown are the events of a run as its owner sees them: the state, or the stream and the text, or the size of a gap.
func (c *clusters) shown(who, id string) (out []string) {
	c.t.Helper()
	status, got := c.call(who, "GET", runs+"/"+id+"/events", "", "")
	require.Equal(c.t, 200, status, got)
	raw, err := json.Marshal(got["events"])
	require.NoError(c.t, err)
	var all []event
	require.NoError(c.t, json.Unmarshal(raw, &all))
	for i, e := range all {
		require.EqualValues(c.t, i+1, e.Position)
		switch e.Type {
		case "state":
			out = append(out, string(e.State))
		case "gap":
			out = append(out, "gap "+strconv.FormatInt(e.Bytes, 10))
		default:
			out = append(out, e.Stream+" "+string(e.Data))
		}
	}
	return out
}

func TestMemberEvents(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	me := c.person()
	m, _ := c.controller(true)
	ids := c.withNeeds(m, me, 3, withOutputs)
	a, b, never := ids[0], ids[1], ids[2]

	got, code := m.tellOutput(fields{"run": a, "number": "1.1"}, fields{"run": b, "number": "1.1"})
	require.Empty(t, code)
	require.Equal(t, []keptOutput{{Run: a, Number: "1.1"}, {Run: b, Number: "1.1", Over: true}}, got, "the number belongs to another run")

	// Both runs begin with their output, one is told already.
	code, _ = m.tell(b, 2, "running", "")
	require.Empty(t, code)
	batch := []fields{
		{"run": a, "number": "1.1", "events": []fields{wrote("stdout", "one"), wrote("stderr", "two")}},
		{"run": b, "number": "1.2", "events": []fields{wrote("stdout", "b")}},
	}
	for range 2 {
		got, code = m.tellOutput(batch...)
		require.Empty(t, code)
		require.Equal(t, []keptOutput{{Run: a, Number: "1.1", Kept: 2, Stdout: 3, Stderr: 3}, {Run: b, Number: "1.2", Kept: 1, Stdout: 1}}, got)
	}
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "stdout one", "stderr two"}, c.shown(me, a))

	// The answer to a longer batch was lost. It comes again from the event that the member knows to be kept.
	more := fields{"run": a, "number": "1.1", "after": 1, "stdout": 3, "events": []fields{wrote("stderr", "two"), {"at": 1, "type": "gap", "stream": "stdout", "bytes": 9}, wrote("stdout", "three")}}
	got, code = m.tellOutput(more)
	require.Empty(t, code)
	require.Equal(t, []keptOutput{{Run: a, Number: "1.1", Kept: 4, Stdout: 17, Stderr: 3}}, got)
	got, code = m.tellOutput(fields{"run": a, "number": "1.1"}, fields{"run": never, "number": "1.3"})
	require.Empty(t, code)
	require.Equal(t, []keptOutput{{Run: a, Number: "1.1", Kept: 4, Stdout: 17, Stderr: 3}, {Run: never, Number: "1.3"}}, got)

	code = m.ask("POST", "runs/"+a+"/1.1/state", fields{"state": "completed", "cause": "The command ended with the status 0.", "exit_status": 0}, nil)
	require.Empty(t, code)
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "stdout one", "stderr two", "gap 9", "stdout three", "ending", "completed"}, c.shown(me, a))

	// Output that is late changes nothing of a run that has ended, and keeps no other from its place.
	got, code = m.tellOutput(fields{"run": a, "number": "1.1", "after": 4, "events": []fields{wrote("stdout", "late")}},
		fields{"run": b, "number": "1.2", "after": 1, "stdout": 1, "events": []fields{wrote("stdout", "c")}})
	require.Empty(t, code)
	require.Equal(t, []keptOutput{{Run: a, Number: "1.1", Over: true}, {Run: b, Number: "1.2", Kept: 2, Stdout: 2}}, got)
	require.Len(t, c.shown(me, a), 10)
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "stdout b", "stdout c"}, c.shown(me, b))
}

func TestMemberEvents_Refused(t *testing.T) {
	c := openClusters(t)
	me := c.person()
	m, _ := c.controller(true)
	id := c.withNeeds(m, me, 1, withOutputs)[0]
	one := func(more fields) fields {
		out := fields{"run": id, "number": "1.1", "events": []fields{wrote("stdout", "x")}}
		for k, v := range more {
			out[k] = v
		}
		return out
	}
	for name, runs := range map[string][]fields{
		"none":             {},
		"the same twice":   {one(nil), one(nil)},
		"no run":           {one(fields{"run": "x"})},
		"no number":        {one(fields{"number": "1"})},
		"before the first": {one(fields{"after": -1})},
		"too many":         {one(fields{"after": mostNumber + 1})},
		"fewer than none":  {one(fields{"stderr": -1})},
		"another stream":   {one(fields{"events": []fields{wrote("stdin", "x")}})},
		"no bytes":         {one(fields{"events": []fields{wrote("stdout", "")}})},
		"too large":        {one(fields{"events": []fields{wrote("stdout", strings.Repeat("x", 1<<20+1))}})},
		"a state":          {one(fields{"events": []fields{{"at": 1, "type": "state", "stream": "stdout"}}})},
		"an empty gap":     {one(fields{"events": []fields{{"at": 1, "type": "gap", "stream": "stdout"}}})},
		"no time":          {one(fields{"events": []fields{{"type": "gap", "stream": "stdout", "bytes": 1}}})},
	} {
		_, code := m.tellOutput(runs...)
		require.Equal(t, "invalid_request", code, name)
	}
	require.NotContains(t, c.shown(me, id), "running")

	_, code := (&controller{c: c, key: "gmk_wrong"}).tellOutput(one(nil))
	require.NotEmpty(t, code)
	c.files.Down(true)
	_, code = m.tellOutput(one(nil))
	require.Equal(t, "store_unavailable", code)
	c.files.Down(false)
	got, code := m.tellOutput(one(nil))
	require.Empty(t, code)
	require.EqualValues(t, 1, got[0].Kept)
}
