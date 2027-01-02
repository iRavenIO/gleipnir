package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ctl "github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/ids"
)

func TestController_ANamespaceForEachOwner(t *testing.T) {
	c := openCluster(t)
	c.confirm()
	one, two := ids.New("usr"), ids.New("usr")
	ask := func(of string) string {
		return c.ask(c.issuer.Token(t, fields{"role": "admin", "sub": of}), 1, long)[0]
	}
	// Two first runs of one owner at once, and then one of another.
	first, second := ask(one), ask(one)
	c.until("both are made", func() bool { return c.base(first) != nil && c.base(second) != nil })
	require.Equal(t, c.space(first), c.space(second))
	for _, id := range []string{first, second} {
		c.says(id, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
		c.until("it ends", c.in(id, "completed"))
	}
	other := ask(two)
	c.until("the other is made", func() bool { return c.base(other) != nil })
	require.True(t, owners.Valid(c.space(first)) && owners.Valid(c.space(other)))
	require.NotEqual(t, c.space(first), c.space(other))
	require.Equal(t, owners.User(c.space(other)), c.base(other)["spec"].(fields)["createdBy"])

	// Nothing in the cluster says who an owner is, and no token of one is written down.
	for _, path := range c.kube.Names() {
		b, err := json.Marshal(c.kube.Read(path))
		require.NoError(t, err)
		for _, secret := range []string{one, two, "token 1 of", "token 2 of"} {
			require.NotContains(t, path+string(b), secret)
		}
	}
}

// An ended run keeps its name for an hour, which is longer than any create can be held up.
func TestController_AnEndedRunStaysOneHour(t *testing.T) {
	c := openCluster(t)
	c.confirm()
	id := c.ask(c.person(), 1, long)[0]
	c.until("it is made", func() bool { return c.base(id) != nil })
	made := c.base(id)
	c.says(id, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("it ends", c.in(id, "completed"))
	c.until("the end is told", func() bool { return c.assignment(id)["status"].(fields)["state"] == string(ctl.Reported) })
	ended, err := time.Parse(time.RFC3339, c.assignment(id)["status"].(fields)["endedAt"].(string))
	require.NoError(t, err)

	c.clock.Add(ended.Add(59 * time.Minute).Sub(c.clock.Now()))
	for range 5 {
		c.turn()
	}
	require.Equal(t, made["metadata"].(fields)["uid"], c.base(id)["metadata"].(fields)["uid"])
	as := c.now.Work.Owners.As(c.space(id))
	require.ErrorIs(t, as.CreateKind(t.Context(), ctl.Runs, c.space(id), fields{"metadata": fields{"name": ctl.NameOf(id)}, "spec": made["spec"]}, nil), kube.ErrExists)

	c.clock.Add(time.Minute)
	c.until("it is gone", func() bool { return c.base(id) == nil && c.assignment(id) == nil })
}

// Somebody removed the namespace of an owner. The next run of the owner has it again.
func TestController_ANamespaceThatIsGone(t *testing.T) {
	c := openCluster(t)
	c.confirm()
	me := c.person()
	id := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(id) != nil })
	space := c.space(id)
	c.kube.Empty(space)
	next := c.ask(me, 1, long)[0]
	c.until("the next is made", func() bool { return c.base(next) != nil })
	require.Equal(t, space, c.space(next))
}
