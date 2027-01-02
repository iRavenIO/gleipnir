package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/domain"
)

type known struct {
	Read int64
	Over bool
}

func TestMemberCalls(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	me := c.person()
	m, _ := c.controller(true)
	ids := c.withNeeds(m, me, 2, withOutputs)
	a, b := ids[0], ids[1]
	at := time.Now().Unix() / 60
	tell := func(run, number string, body fields) (out known, code string) {
		code = m.ask("POST", "runs/"+run+"/"+number+"/calls", body, &out)
		return out, code
	}
	call := fields{"minute": at, "host": "example.com", "count": 2}

	for range 2 {
		out, code := tell(a, "1.1", fields{"after": 0, "read": 5, "calls": []fields{call}})
		require.Empty(t, code)
		require.Equal(t, known{Read: 5}, out)
	}
	out, code := tell(a, "1.1", fields{"after": 0, "read": 0})
	require.Empty(t, code)
	require.Equal(t, known{Read: 5}, out, "a question changes nothing")
	out, code = tell(b, "1.1", fields{"after": 0, "read": 5, "calls": []fields{call}})
	require.Empty(t, code)
	require.True(t, out.Over, "the number belongs to another run")

	for field, body := range map[string]fields{
		"after": {"after": -1, "read": 0},
		"read":  {"after": 5, "read": 4},
		"seal":  {"after": 5, "read": 6, "seal": "no"},
		"calls": {"after": 5, "read": 6, "calls": []fields{{"minute": at, "count": 0}}},
	} {
		_, code = tell(a, "1.1", body)
		require.Equal(t, "invalid_request", code, field)
	}
	for _, bad := range []fields{
		{"minute": at + 2*24*60, "count": 1},
		{"minute": at, "count": 1, "failed": 2},
		{"minute": at, "count": 1, "refused": true, "host": "example.com"},
		{"minute": at, "count": 1, "host": strings.Repeat("a", domain.MostHost+1)},
		{"minute": at, "count": 1, "host": "a\nb"},
	} {
		_, code = tell(a, "1.1", fields{"after": 5, "read": 6, "calls": []fields{bad}})
		require.Equal(t, "invalid_request", code, bad)
	}
	_, code = tell(a, "1.1", fields{"after": 5, "read": 6, "calls": make([]fields, domain.MostCalls+1)})
	require.Equal(t, "invalid_request", code)
	_, code = tell(a, "1.1", fields{"after": 5, "read": 5, "calls": []fields{call}})
	require.Equal(t, "invalid_request", code, "calls without a record")

	kept, err := c.store.CallsToRecord(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, kept, 1)
	require.Equal(t, domain.Calls{Minute: at, Host: "example.com", Count: 2}, kept[0].Calls)
}

func logged(seq int64, kind, trust, outcome string, at time.Time, attrs fields) client.Event {
	b, err := json.Marshal(fields{"kind": kind, "trust": trust, "outcome": outcome, "ts": at.UnixMicro(), "attrs": attrs})
	if err != nil {
		panic(err)
	}
	return client.Event{Kind: "record", Seq: seq, Data: b}
}

// The log of the base is counted once, also when the connection breaks and when the controller dies in the middle.
func TestController_TheCallsOfARun(t *testing.T) {
	c, me := openCarrier(t)
	first := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)
	later := first.Add(time.Minute)
	web := fields{"host": "example.com", "ruleId": "web", "bytesUp": 10, "bytesDown": 20}
	seal := client.Event{Kind: "seal", Data: []byte(`{"seal":1}`)}
	c.core.set(func() {
		c.core.open, c.core.cut = true, 2
		c.core.log = []client.Event{
			logged(1, "net", "host", "ok", first, web),
			logged(2, "net", "host", "error", first, web),
			logged(3, "net", "guest", "ok", first, web),
			logged(4, "exec", "host", "ok", first, nil),
			logged(5, "blocked", "host", "blocked", first, fields{"host": "evil.example.com", "ruleId": "default"}),
			logged(6, "net", "host", "ok", later, web),
		}
	})
	id := c.ask(me, 1, long)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
	kept := func() (out []domain.Calls) {
		rows, err := c.store.CallsToRecord(t.Context(), 100)
		require.NoError(t, err)
		for _, r := range rows {
			require.Equal(t, id, r.Run)
			out = append(out, r.Calls)
		}
		return out
	}
	minute := first.Unix() / 60
	sums := func() map[domain.Calls]int64 {
		out := map[domain.Calls]int64{}
		for _, k := range kept() {
			n := k.Count
			k.Count, k.Failed, k.Up, k.Down = 0, 0, 0, 0
			out[k] += n
		}
		return out
	}
	c.until("the first minute is told", func() bool { return len(kept()) >= 2 })

	c.now.Close()
	c.core.set(func() {
		c.core.log = append(c.core.log, logged(7, "net", "host", "ok", later, web), seal)
		c.core.open = false
	})
	c.start()
	o := c.base(id)["status"].(fields)
	o["state"], o["end"] = "completed", fields{"reason": "exited", "exitStatus": 0}
	c.core.set(func() { c.core.parts["patch"] = []byte("diff") })
	c.says(id, o)
	c.until("the end", func() bool { s, _ := c.state(id); return domain.State(s).Ended() })

	require.Equal(t, map[domain.Calls]int64{
		{Minute: minute, Host: "example.com", Rule: "web"}:     2,
		{Minute: minute, Refused: true, Rule: "default"}:       1,
		{Minute: minute + 1, Host: "example.com", Rule: "web"}: 2,
	}, sums())
	var failed, up int64
	rows, err := c.store.CallsToRecord(t.Context(), 100)
	require.NoError(t, err)
	for _, r := range rows {
		failed, up = failed+r.Failed, up+r.Up
	}
	require.Equal(t, []int64{1, 40}, []int64{failed, up})
	require.NoError(t, c.store.CallsRecorded(t.Context(), rows))
	ends, err := c.store.EndsToRecord(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, ends, 1)
	sum := sha256.Sum256(seal.Data)
	require.Equal(t, []any{int64(4), int64(1), hex.EncodeToString(sum[:])}, []any{ends[0].Calls, ends[0].CallsRefused, ends[0].Seal})
}
