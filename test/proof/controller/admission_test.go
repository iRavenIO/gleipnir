//go:build proof

package controller

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	ruleName = "gleipnir-namespaces"
	ruled    = "gl-aruleforthenamespace"
	unmade   = "gl-nobodymadethisoneyet"
)

// with calls the cluster with one token and nothing else.
func with(token, in string, args ...string) (string, error) {
	c := exec.Command("kubectl", append([]string{"--kubeconfig=/dev/null", "--server=" + os.Getenv("CLUSTER_SERVER"),
		"--certificate-authority=" + os.Getenv("CLUSTER_CA"), "--token=" + token}, args...)...)
	c.Stdin = strings.NewReader(in)
	said, err := c.CombinedOutput()
	return string(said), err
}

// marked is a namespace with our label. more goes behind the labels.
func marked(name, label, more string) string {
	return fmt.Sprintf(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":%q,"labels":{"gleipnir.iraven.io/managed":"true"%s}%s}}`, name, label, more)
}

func binding(namespace, name, kind, role string, subjects ...string) string {
	return fmt.Sprintf(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"namespace":%q,"name":%q},
		"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":%q,"name":%q},"subjects":[%s]}`, namespace, name, kind, role, strings.Join(subjects, ","))
}

func subject(namespace, name string) string {
	return fmt.Sprintf(`{"kind":"ServiceAccount","namespace":%q,"name":%q}`, namespace, name)
}

// TestRule tries each row of the rule with the real credential of the controller. It comes first, since it takes a minute and not an hour.
func TestRule(t *testing.T) {
	w := work(t)
	owner(t, w, ruled) // what an owner needs passes the rule
	mine, err := w.Kube.Token()
	require.NoError(t, err)
	theirs, err := w.Owners.As(ruled).Token()
	require.NoError(t, err)

	const base = "aviary-system"
	ownerOf, group := subject(ruled, "owner"), `{"kind":"Group","apiGroup":"rbac.authorization.k8s.io","name":"system:authenticated"}`
	self := subject(home, account)
	const onlyOwners, onlyInside, onlyBound = "makes and removes only the namespaces of owners", "writes only into the namespaces of owners", "binds only the roles of an owner"
	for name, c := range map[string]struct{ in, says string }{
		"a namespace of another name":   {marked("other", "", ""), onlyOwners},
		"without the label":             {`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"` + unmade + `"}}`, onlyOwners},
		"a second label":                {marked(unmade, `,"a":"b"`, ""), "no other label and no annotation"},
		"an annotation":                 {marked(unmade, "", `,"annotations":{"a":"b"}`), "no other label and no annotation"},
		"a write in default":            {`{"apiVersion":"v1","kind":"ResourceQuota","metadata":{"namespace":"default","name":"owner"}}`, onlyInside},
		"Secrets for itself":            {binding(ruled, "x", "ClusterRole", "gleipnir-owner-keys", self), onlyBound},
		"runs for itself":               {binding(ruled, "x", "ClusterRole", "gleipnir-owner", self), onlyBound},
		"tokens for another":            {binding(ruled, "x", "ClusterRole", "gleipnir-owner-token", subject("team", "default")), onlyBound},
		"two subjects":                  {binding(ruled, "x", "ClusterRole", "gleipnir-owner", ownerOf, ownerOf), onlyBound},
		"a group":                       {binding(ruled, "x", "ClusterRole", "gleipnir-owner", group), onlyBound},
		"the owner of another":          {binding(ruled, "x", "ClusterRole", "gleipnir-owner", subject(space, "owner")), onlyBound},
		"the way to the base, for self": {binding(base, ruled, "Role", "aviary-client", self), onlyBound},
		"the way under another name":    {binding(base, "x", "Role", "aviary-client", ownerOf), onlyBound},
		"an account of another name":    {`{"apiVersion":"v1","kind":"ServiceAccount","metadata":{"namespace":"` + ruled + `","name":"other"},"automountServiceAccountToken":false}`, "makes only the account of an owner"},
		"another object at home":        {`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"gleipnir","name":"other"}}`, onlyInside},
	} {
		t.Run(name, func(t *testing.T) {
			require.True(t, json.Valid([]byte(c.in)), c.in)
			said, err := with(mine, c.in, "create", "--validate=false", "-f", "-")
			require.Error(t, err, said)
			require.Contains(t, said, ruleName)
			require.Contains(t, said, c.says)
		})
	}

	// The rights refuse these too. So the rule is asked again while the account may bind every role.
	t.Run("roles that the rights do not name", func(t *testing.T) {
		for _, in := range []string{binding(ruled, "x", "ClusterRole", "cluster-admin", ownerOf), binding(base, ruled+"x", "Role", "other", ownerOf)} {
			said, err := with(mine, in, "create", "--validate=false", "-f", "-")
			require.Error(t, err, said)
			wider(t)
			said, err = with(mine, in, "create", "--validate=false", "-f", "-")
			require.Error(t, err, said)
			require.Contains(t, said, onlyBound)
		}
	})
	t.Run("removing", func(t *testing.T) {
		said, err := with(mine, "", "delete", "namespace", "team", "--wait=false")
		require.Error(t, err)
		require.Contains(t, said, onlyOwners)
		said, err = with(mine, "", "-n", base, "delete", "rolebinding", "gleipnir-controller", "--wait=false")
		require.Error(t, err)
		require.Contains(t, said, "removes only the bindings of owners")
	})
	t.Run("the mark, for the administrator", func(t *testing.T) {
		for _, args := range [][]string{
			{"label", "namespace", "default", "gleipnir.iraven.io/managed=true"},
			{"label", "namespace", ruled, "gleipnir.iraven.io/managed-"},
			{"label", "--overwrite", "namespace", ruled, "gleipnir.iraven.io/managed=false"},
		} {
			said, err := exec.Command("kubectl", args...).CombinedOutput()
			require.Error(t, err, args)
			require.Contains(t, string(said), "Only the controller of Gleipnir marks a namespace", args)
		}
	})
	t.Run("the life of a token", func(t *testing.T) {
		said, err := with(mine, "", "-n", ruled, "create", "token", "owner", "--duration=601s")
		require.Error(t, err)
		require.Contains(t, said, "holds for 600 seconds at most")
		_, err = with(mine, "", "-n", ruled, "create", "token", "owner", "--duration=600s")
		require.NoError(t, err)
	})
	t.Run("the type of a Secret", func(t *testing.T) {
		in := `{"apiVersion":"v1","kind":"Secret","type":"kubernetes.io/service-account-token","metadata":{"namespace":"` + ruled + `","name":"x","annotations":{"kubernetes.io/service-account.name":"owner"}}}`
		said, err := with(theirs, in, "create", "--validate=false", "-f", "-")
		require.Error(t, err)
		require.Contains(t, said, "has the type Opaque")
		said, err = with(theirs, strings.Replace(in, "kubernetes.io/service-account-token", "Opaque", 1), "create", "--validate=false", "-f", "-")
		require.NoError(t, err, said)
		_, err = with(theirs, "", "-n", ruled, "delete", "secret", "x", "--wait=false")
		require.NoError(t, err)
	})

	// Without the rule the first of them passes, so the tests above prove the rule and nothing else.
	t.Run("without the rule", func(t *testing.T) {
		was := kubectl(t, "", "get", "validatingadmissionpolicybinding", ruleName, "-o", "json")
		kubectl(t, "", "delete", "validatingadmissionpolicybinding", ruleName)
		try := func() error {
			_, err := with(mine, marked("other", "", ""), "create", "--dry-run=server", "--validate=false", "-f", "-")
			return err
		}
		require.Eventually(t, func() bool { return try() == nil }, time.Minute, time.Second)
		var o map[string]any
		require.NoError(t, json.Unmarshal([]byte(was), &o))
		for _, f := range []string{"uid", "resourceVersion", "creationTimestamp", "generation", "managedFields"} {
			delete(o["metadata"].(map[string]any), f)
		}
		back, err := json.Marshal(o)
		require.NoError(t, err)
		kubectl(t, string(back), "create", "-f", "-")
		require.Eventually(t, func() bool { return try() != nil }, time.Minute, time.Second)
	})
}

// wider lets the controller bind every role until the test ends, as a fault in the rights would.
func wider(t *testing.T) {
	t.Helper()
	kubectl(t, `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"proof-wider"},
		"rules":[{"apiGroups":["rbac.authorization.k8s.io"],"resources":["roles","clusterroles"],"verbs":["bind"]}]}`, "apply", "-f", "-")
	kubectl(t, `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding","metadata":{"name":"proof-wider"},
		"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"proof-wider"},"subjects":[`+subject(home, account)+`]}`, "apply", "-f", "-")
	t.Cleanup(func() {
		kubectl(t, "", "delete", "clusterrolebinding,clusterrole", "proof-wider", "--ignore-not-found")
	})
	require.Eventually(t, func() bool {
		said, _ := exec.Command("kubectl", "auth", "can-i", "bind", "clusterroles/cluster-admin", "--as=system:serviceaccount:"+home+":"+account).Output()
		return strings.TrimSpace(string(said)) == "yes"
	}, time.Minute, time.Second)
}
