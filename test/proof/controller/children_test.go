//go:build proof

package controller

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/gleipnir/internal/domain"
)

// children is a part of TestCommand: a run is stopped while three that it started are running.
func (i *installation) children(t *testing.T) {
	pods := func() map[string]bool {
		out := map[string]bool{}
		for _, pod := range strings.Fields(kubectl(t, "", "get", "pods", "-A", "-o", `jsonpath={range .items[*]}{.metadata.uid}{"\n"}{end}`)) {
			out[pod] = true
		}
		return out
	}
	before := pods()
	parent := i.ask(1, "sleep", "800")
	i.until("the parent runs", 4*time.Minute, func() bool { return i.states(parent)[string(domain.Running)] == 1 })

	// The box cannot reach this installation, which has no public address. So the test makes the calls of the program.
	i.caller = i.issuer.Run(t, i.person, parent[0], nil, api.MayCreate, api.MayRead, api.MayControl)
	defer func() { i.caller = "" }()
	var made []string
	for range 3 {
		status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": domain.ImageStandard, "command": []string{"sleep", "700"}})
		require.Equal(t, 201, status, out)
		require.Equal(t, parent[0], out["parent"])
		made = append(made, out["id"].(string))
	}
	i.until("the children run", 4*time.Minute, func() bool { return i.states(made)[string(domain.Running)] == 3 })
	i.caller = i.issuer.Run(t, i.person, made[0], nil, api.MayCreate)
	status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": domain.ImageStandard, "command": []string{"true"}})
	require.Equal(t, 409, status, out)
	i.caller = ""

	boxes := pods()
	for pod := range before {
		delete(boxes, pod)
	}
	require.GreaterOrEqual(t, len(boxes), 4, "each run has a pod")
	status, out = i.call("POST", "runs/"+parent[0]+"/stop", nil)
	require.Less(t, status, 300, out)
	all := append(made, parent...)
	i.until("all four end", 3*time.Minute, func() bool { return i.states(all)[string(domain.Interrupted)] == 4 })
	for n, run := range all {
		_, shown := i.call("GET", "runs/"+run, nil)
		want := domain.ParentCause
		if n == 3 {
			want = domain.StoppedCause
		}
		require.Equal(t, want, shown["cause"], run)
	}
	i.until("no pod of them is left", 3*time.Minute, func() bool {
		for pod := range pods() {
			if boxes[pod] {
				return false
			}
		}
		return true
	})
}
