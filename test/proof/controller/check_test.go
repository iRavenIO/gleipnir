//go:build proof

package controller

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/controller/check"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/odin/pkg/clock"
)

// looked runs the command of an administrator. It fails exactly when the place is refused.
func looked(t *testing.T) place.Check {
	t.Helper()
	c := exec.Command(os.Getenv("GLEIPNIR"), "check-place", "--json")
	var said, wrong bytes.Buffer
	c.Stdout, c.Stderr = &said, &wrong
	err := c.Run()
	var r place.Check
	require.NoError(t, json.Unmarshal(said.Bytes(), &r), "%s%s", said.String(), wrong.String())
	for _, l := range r.Lines {
		t.Logf("%-12s %-24s %s", l.State, l.Name, l.Say)
	}
	require.Equal(t, r.Refused() != nil, err != nil, wrong.String())
	nothing(t)
	return r
}

// nothing holds that no check left a namespace, or the object of an owner.
func nothing(t *testing.T) {
	t.Helper()
	left := kubectl(t, "", "get", "namespaces,owners.gleipnir.iraven.io", "-o", "name") + kubectl(t, "", "-n", "aviary-system", "get", "rolebindings", "-o", "name")
	for _, ours := range []string{check.SpaceOfCommand, check.SpaceOfController, "gleipnir-network-check", "gleipnir-check-refused"} {
		require.NotContains(t, left, ours)
	}
}

func says(t *testing.T, r place.Check, name string, state place.State, what string) {
	t.Helper()
	for _, l := range r.Lines {
		if l.Name == name {
			require.Equal(t, state, l.State, l.Say)
			require.Contains(t, l.Say, what)
			return
		}
	}
	require.Fail(t, "there is no line "+name)
}

// without takes an object away, or puts in another one, until the returned function puts the first one back.
func without(t *testing.T, kind, name string, change func(map[string]any) bool) (back func()) {
	t.Helper()
	var was, is map[string]any
	raw := kubectl(t, "", "get", kind, name, "-o", "json")
	require.NoError(t, json.Unmarshal([]byte(raw), &was))
	require.NoError(t, json.Unmarshal([]byte(raw), &is))
	for _, o := range []map[string]any{was, is} {
		m := o["metadata"].(map[string]any)
		delete(m, "resourceVersion")
		delete(m, "uid")
		delete(o, "status")
	}
	put := func(o map[string]any) {
		b, err := json.Marshal(o)
		require.NoError(t, err)
		if exec.Command("kubectl", "get", kind, name).Run() == nil {
			kubectl(t, string(b), "replace", "-f", "-")
		} else {
			kubectl(t, string(b), "create", "-f", "-")
		}
	}
	if change(is) {
		put(is)
	} else {
		kubectl(t, "", "delete", kind, name)
	}
	return func() { put(was) }
}

func TestCheck(t *testing.T) {
	r := looked(t)
	for _, l := range r.Lines {
		require.Equal(t, place.OK, l.State, "%+v", l)
		require.False(t, l.Warning, "%+v", l)
	}
	require.Equal(t, []any{[]string{"normal"}, true, place.StoreEtcd}, []any{r.Levels, r.SeparateNodes, r.Store})

	// The controller looks with its own rights, which the administrator only borrowed.
	w := work(t)
	c := check.Checker{Owners: &owners.Owners{Kube: w.Kube, Self: account, Clock: clock.System{}}, Space: check.SpaceOfController, Clock: clock.System{},
		Levels: map[string]string{"normal": "container"}, Pause: time.Second}
	r = c.Run(t.Context())
	require.Nil(t, r.Refused(), "%+v", r.Lines)
	says(t, r, "network rules", place.NotChecked, "may make no pod")
	says(t, r, "rule of Gleipnir", place.OK, "refuses")
	says(t, r, "rights of the controller", place.OK, "no more")
	says(t, r, "rights of an owner", place.OK, "no more")
	require.Equal(t, place.StoreEtcd, r.Store)
	nothing(t)

	// One that is killed in the middle leaves its namespaces, and the next one removes them. Each thing that is taken away is named in that one run.
	kill := exec.Command(os.Getenv("GLEIPNIR"), "check-place")
	require.NoError(t, kill.Start())
	require.Eventually(t, func() bool {
		return exec.Command("kubectl", "get", "namespace", "gleipnir-network-check").Run() == nil
	}, time.Minute, 200*time.Millisecond)
	require.NoError(t, kill.Process.Kill())
	_ = kill.Wait()
	require.Contains(t, kubectl(t, "", "get", "namespaces"), "gleipnir-network-check")
	gone := func(map[string]any) bool { return false }
	const binding = "validatingadmissionpolicybindings.admissionregistration.k8s.io"
	for _, back := range []func(){
		without(t, binding, ruleName, gone), without(t, binding, "aviary-operator", gone),
		without(t, "clusterroles.rbac.authorization.k8s.io", "gleipnir-controller", func(role map[string]any) bool {
			rules := role["rules"].([]any)
			for _, r := range rules {
				rule := r.(map[string]any)
				if strings.Contains(strings.Join(texts(rule["resources"]), " "), "resourcequotas") {
					rule["resources"] = []string{"serviceaccounts"}
				}
			}
			return true
		}),
	} {
		defer back()
	}
	// The API server takes a moment to learn of a rule or a right.
	time.Sleep(10 * time.Second)
	r = looked(t)
	says(t, r, "rule of Gleipnir", place.Missing, "lets pass a namespace of another name")
	says(t, r, "rules of Aviary", place.Missing, "aviary-operator is not there")
	says(t, r, "rights of the controller", place.Missing, "resourcequotas (create)")
	says(t, r, "network rules", place.OK, "keeps rules")
}

func texts(v any) (out []string) {
	all, _ := v.([]any)
	for _, s := range all {
		out = append(out, s.(string))
	}
	return out
}
