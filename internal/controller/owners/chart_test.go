package owners

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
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
	require.Equal(t, Rights("gleipnir"), Roles(rights(objects)))
	for _, o := range objects {
		if o["kind"] != "ClusterRoleBinding" && o["kind"] != "RoleBinding" {
			continue
		}
		require.Equal(t, "gleipnir-controller", o["roleRef"].(fields)["name"], "nobody has a role of an owner before an owner is there")
		require.Equal(t, []any{fields{"kind": "ServiceAccount", "name": "gleipnir-controller", "namespace": "gleipnir"}}, o["subjects"])
	}
}

// Whatever the controller may write is under the rule.
func TestChart_TheRuleSeesAllThatTheControllerWrites(t *testing.T) {
	_, objects := chart(t, "gleipnir", nil)
	held := map[string]bool{}
	for _, o := range objects {
		if o["kind"] != "ValidatingAdmissionPolicy" {
			continue
		}
		spec := o["spec"].(fields)
		require.Equal(t, "Fail", spec["failurePolicy"])
		for _, r := range spec["matchConstraints"].(fields)["resourceRules"].([]any) {
			rule := r.(fields)
			require.Equal(t, []string{"CREATE", "UPDATE", "DELETE"}, words(rule["operations"]))
			for _, k := range words(rule["resources"]) {
				held[strings.TrimPrefix(words(rule["apiGroups"])[0]+"/"+k, "/")] = true
			}
		}
	}
	require.True(t, held["serviceaccounts/token"])
	for role, of := range rights(objects) {
		if !strings.HasSuffix(role, "gleipnir-controller") {
			continue
		}
		for what, verbs := range of {
			kind, _, _ := strings.Cut(what, " ")
			group, _, _ := strings.Cut(kind, "/")
			if !strings.ContainsAny(verbs, "cud") || verbs == "bind" || verbs == "get list" || verbs == "list" || verbs == "get" {
				continue
			}
			require.True(t, held[kind] || held[group+"/*/*"], "%s: %s", role, kind)
		}
	}
}

// The rule follows the names of the accounts, and none of the usual ones is left in it.
func TestChart_OtherNames(t *testing.T) {
	text, objects := chart(t, "elsewhere", func(v fields) {
		v["account"] = "speaker"
		v["base"] = fields{"namespace": "birds", "operator": "keeper", "clientRole": "guest"}
	})
	i := slices.IndexFunc(objects, func(o fields) bool { return o["kind"] == "ValidatingAdmissionPolicy" })
	rule, err := yaml.Marshal(objects[i]["spec"])
	require.NoError(t, err)
	for _, want := range []string{"system:serviceaccount:elsewhere:speaker", "'elsewhere', 'speaker'", "'birds', 'keeper'", "== 'guest'", "== 'birds'"} {
		require.Contains(t, strings.Join(strings.Fields(string(rule)), " "), want)
	}
	// The rules of the base have names that nobody chooses.
	text = strings.ReplaceAll(text, "[aviary-runs, aviary-namespaces, aviary-operator]", "")
	for _, usual := range []string{"aviary-system", "aviary-operator", "aviary-client"} {
		require.NotContains(t, text, usual)
	}
	all := slices.Collect(maps.Keys(rights(objects)))
	slices.Sort(all)
	require.Equal(t, []string{"birds/gleipnir-controller", "elsewhere/gleipnir-controller", "gleipnir-controller", roleOwner, roleKeys, roleToken, "kube-system/gleipnir-controller"}, all)
}
