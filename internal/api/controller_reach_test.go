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

// The keys of a run reach its gateway beside the credential, each with a rule for its own host.
func TestController_KeysForTheGateway(t *testing.T) {
	c, me := openCarrier(t)
	h, _ := c.reaches()
	id := c.ask(me, 1, keyed(`"scopes":["huginn.call"],`, aKey))[0]
	alone := c.ask(me, 1, keyed("", aKey))[0]
	c.until("the runs are made", func() bool { return c.base(id) != nil && c.base(alone) != nil })
	secret := fields{"name": "model", "use": fields{"hosts": []any{"api.example.com"}, "header": "x-api-key", "format": "{secret}", "variable": "MODEL_KEY"}}
	rule := fields{"id": "model", "host": "api.example.com", "maxRequestBytes": float64(1 << 30), "methods": []any{"POST"}, "paths": []any{"/v1/messages"}}
	spec := c.base(alone)["spec"].(fields)
	require.Equal(t, []any{secret}, spec["secrets"])
	require.Equal(t, []any{rule}, spec["settings"].(fields)["run.network.allow"])
	require.EqualValues(t, 60, spec["settings"].(fields)["run.maxMinutes"])
	spec = c.base(id)["spec"].(fields)
	require.Len(t, spec["secrets"], 2)
	require.Equal(t, secret, spec["secrets"].([]any)[1])
	require.Equal(t, rule, spec["settings"].(fields)["run.network.allow"].([]any)[1])

	given := func() (out map[string]string) { c.core.set(func() { out = c.core.secrets }); return out }
	c.says(id, fields{"state": "waiting"})
	c.until("the gateway has both", func() bool { return given() != nil })
	require.Equal(t, map[string]string{"installation": h.last[id], "model": theWord}, given())
	asked, err := json.Marshal(c.core.asked)
	require.NoError(t, err)
	want, err := json.Marshal(spec["secrets"])
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(asked), "the base compares the two")

	c.core.set(func() { c.core.secrets = nil })
	c.says(alone, fields{"state": "waiting"})
	c.until("the other gateway has its key", func() bool { return given() != nil })
	require.Equal(t, map[string]string{"model": theWord}, given())
	for _, run := range []string{id, alone} {
		objects, err := json.Marshal(c.base(run))
		require.NoError(t, err)
		require.NotContains(t, string(objects), theWord)
	}
}
