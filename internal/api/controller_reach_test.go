package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// The credential of a run reaches the gateway of this run, and neither the objects of the cluster nor the program.
func TestController_ACredentialForTheGateway(t *testing.T) {
	c, me := openCarrier(t)
	h, _ := c.reaches()
	id := c.ask(me, 1, reaching)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	spec := c.base(id)["spec"].(fields)
	require.Equal(t, []any{fields{"name": "installation", "use": fields{"hosts": []any{"odin.example.com"}, "header": "authorization",
		"format": "Bearer {secret}", "variable": "ODIN_TOKEN"}}}, spec["secrets"])
	require.Equal(t, []any{fields{"id": "installation", "host": "odin.example.com", "maxRequestBytes": float64(1 << 30),
		"methods": []any{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}}}, spec["settings"].(fields)["run.network.allow"])
	require.Regexp(t, "^sha384:[0-9a-f]{96}$", spec["requestDigest"])
	require.EqualValues(t, 55, spec["settings"].(fields)["run.maxMinutes"])
	require.Equal(t, 1, h.given)

	c.core.set(func() { c.core.unknown, c.core.fail = 1, 1 })
	c.says(id, fields{"state": "waiting"})
	given := func() (out map[string]string) { c.core.set(func() { out = c.core.secrets }); return out }
	c.until("the gateway has it", func() bool { return given() != nil })
	require.Equal(t, map[string]string{"installation": h.last[id]}, given())
	require.Equal(t, spec["requestDigest"], c.core.sealed)
	asked, err := json.Marshal(c.core.asked)
	require.NoError(t, err)
	want, err := json.Marshal(spec["secrets"])
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(asked), "the base compares the two")
	objects, err := json.Marshal(c.base(id))
	require.NoError(t, err)
	require.NotContains(t, string(objects), `"`+h.last[id]+`"`)

	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
}

func TestController_ACredentialThatHasEnded(t *testing.T) {
	c, me := openCarrier(t)
	h, _ := c.reaches()
	id := c.ask(me, 1, reaching)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	h.mu.Lock()
	h.refuses = "user_"
	h.mu.Unlock()
	c.says(id, fields{"state": "waiting"})
	c.until("the run is stopped", func() bool { return c.base(id)["spec"].(fields)["stop"] == true })
	c.says(id, fields{"state": "interrupted", "end": fields{"reason": "stopped"}})
	c.until("the end", c.in(id, "interrupted"))
	_, cause := c.state(id)
	require.Contains(t, cause, "credential_ended")
	require.Nil(t, c.core.secrets)
}

func TestController_AnAddressWithoutTLS(t *testing.T) {
	c, me := openCarrier(t)
	c.reaches()
	for address, want := range map[string]string{"http://odin.example.com": "https", "https://10.0.0.1": "by a name", "https://odin.example.com:8443": "port 443"} {
		c.handlers.Address = func() string { return address }
		id := c.ask(me, 1, reaching)[0]
		c.until("the end", c.in(id, "failed"))
		_, cause := c.state(id)
		require.Contains(t, cause, want)
		require.Nil(t, c.base(id))
	}
}
