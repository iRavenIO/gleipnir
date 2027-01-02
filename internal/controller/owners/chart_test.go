package owners

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"text/template"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

type fields = map[string]any

// chart renders the chart, which uses nothing of Helm but the values and the namespace of the release, for an installation with these names.
func chart(t *testing.T, namespace string, change func(values fields)) (text string, objects []fields) {
	t.Helper()
	raw, err := os.ReadFile("../../../chart/values.yaml")
	require.NoError(t, err)
	values := fields{}
	require.NoError(t, yaml.Unmarshal(raw, &values))
	if change != nil {
		change(values)
	}
	files, err := filepath.Glob("../../../chart/templates/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	var all bytes.Buffer
	for _, f := range files {
		one, err := template.New(filepath.Base(f)).Option("missingkey=error").ParseFiles(f)
		require.NoError(t, err)
		all.WriteString("---\n")
		require.NoError(t, one.Execute(&all, fields{"Values": values, "Release": fields{"Namespace": namespace}}))
	}
	for d := yaml.NewDecoder(strings.NewReader(all.String())); ; {
		var o fields
		err := d.Decode(&o)
		if errors.Is(err, io.EOF) {
			return all.String(), objects
		}
		require.NoError(t, err)
		if o != nil {
			objects = append(objects, o)
		}
	}
}

func words(v any) (out []string) {
	all, _ := v.([]any)
	for _, w := range all {
		out = append(out, w.(string))
	}
	return out
}

func named(o fields) string {
	m := o["metadata"].(fields)
	at, _ := m["namespace"].(string)
	return strings.TrimPrefix(at+"/", "/") + m["name"].(string)
}

// rights are those of each role: the group and the kind, with a name if the right is for one object, and what may be done.
func rights(objects []fields) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, o := range objects {
		if o["kind"] != "ClusterRole" && o["kind"] != "Role" {
			continue
		}
		of := map[string]string{}
		for _, r := range o["rules"].([]any) {
			rule := r.(fields)
			names := words(rule["resourceNames"])
			if names == nil {
				names = []string{""}
			}
			for _, g := range words(rule["apiGroups"]) {
				for _, k := range words(rule["resources"]) {
					for _, n := range names {
						what := strings.TrimSuffix(strings.TrimPrefix(g+"/"+k+" "+n, "/"), " ")
						of[what] = strings.TrimSpace(of[what] + " " + strings.Join(words(rule["verbs"]), " "))
					}
				}
			}
		}
		out[named(o)] = of
	}
	return out
}

func TestChart_TheRightsAndNoMore(t *testing.T) {
	_, objects := chart(t, "gleipnir", nil)
	const (
		ours = "create get list watch update patch delete"
		rbac = "rbac.authorization.k8s.io/"
	)
	require.Equal(t, map[string]map[string]string{
		"gleipnir-controller": {
			"gleipnir.iraven.io/owners": ours, "gleipnir.iraven.io/owners/status": ours,
			"gleipnir.iraven.io/assignments": ours, "gleipnir.iraven.io/assignments/status": ours,
			"aviary.iraven.io/clusterpolicies": "get list",
			"namespaces":                       "create get delete",
			"serviceaccounts":                  "create",
			"resourcequotas":                   "create",
			rbac + "rolebindings":              "create delete",
			rbac + "clusterroles " + roleOwner: "bind",
			rbac + "clusterroles " + roleKeys:  "bind",
			rbac + "clusterroles " + roleToken: "bind",
		},
		baseNamespace + "/gleipnir-controller": {rbac + "roles " + roleBase: "bind"},
		"gleipnir/gleipnir-controller": {
			"gleipnir.iraven.io/members": "get list watch patch", "gleipnir.iraven.io/members/status": "get list watch patch",
			"secrets gleipnir-member":    "get patch",
			"configmaps":                 "create get list update delete",
			"coordination.k8s.io/leases": "create", "coordination.k8s.io/leases gleipnir-controller": "get patch",
		},
		roleOwner: {
			"aviary.iraven.io/runs":        "create get list watch patch delete use",
			"aviary.iraven.io/runaccesses": "create get list delete",
			"secrets":                      "create get delete",
		},
		roleKeys:  {"secrets": "get"},
		roleToken: {"serviceaccounts/token " + Account: "create"},
	}, rights(objects))
	for _, o := range objects {
		if o["kind"] != "ClusterRoleBinding" && o["kind"] != "RoleBinding" {
			continue
		}
		require.Equal(t, "gleipnir-controller", o["roleRef"].(fields)["name"], "nobody has a role of an owner before an owner is there")
		require.Equal(t, []any{fields{"kind": "ServiceAccount", "name": "gleipnir-controller", "namespace": "gleipnir"}}, o["subjects"])
	}
}
