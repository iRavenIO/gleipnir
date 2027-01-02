package check

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/odin/pkg/testkit"
)

type fields = map[string]any

const home = "test"

// world is a cluster with the charts, as a real one answers. A test takes one thing away.
type world struct {
	t      *testing.T
	server *kubetest.Server
	url    string
	// holds are the rules that refuse, and rights those of the controller, of an owner and of an owner in the namespace of the base.
	holds  map[string]bool
	rights map[string]map[string]map[string]string
	more   []right
	// asker is how the pod that asks ends, with what it says.
	asker, says string
	kinds       map[string][]string
	lacks       string
	dry         int
}

const (
	nodesAt    = "/api/v1/nodes/"
	policyAt   = "/apis/aviary.iraven.io/v1alpha1/clusterpolicies/aviary"
	rulesAt    = "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/"
	bindsAt    = "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/"
	webhooksAt = "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/"
	spacesAt   = "/api/v1/namespaces/"
)

func machine(name string, labels, notes map[string]string, kubelet string, taints ...any) fields {
	return fields{"metadata": fields{"name": name, "labels": labels, "annotations": notes}, "spec": fields{"taints": taints},
		"status": fields{"conditions": []any{fields{"type": "Ready", "status": "True"}},
			"nodeInfo": fields{"kernelVersion": "6.8.0", "containerRuntimeVersion": "containerd://2.1.0", "kubeletVersion": kubelet}}}
}

func open(t *testing.T) *world {
	all := owners.Rights(home)
	w := &world{t: t, server: kubetest.New(t, testkit.Clock(time.Now())), asker: "Succeeded",
		holds: map[string]bool{ruleOfOwners: true, ruleOfRuns: true, "aviary-namespaces": true, baseOperator: true},
		rights: map[string]map[string]map[string]string{
			"controller": {home: union(all[owners.RoleController], all[home+"/"+owners.RoleController]),
				baseSpace:     union(all[owners.RoleController], all[baseSpace+"/"+owners.RoleController]),
				"kube-system": union(all[owners.RoleController], all["kube-system/"+owners.RoleController]),
				"gl-":         union(all[owners.RoleController], all["gleipnir-owner-token"])},
			"owner": {baseSpace: owners.WayToBase(), "gl-": all["gleipnir-owner"]}},
		kinds: map[string][]string{aviary: {"runs", "runs/status", "runaccesses", "clusterpolicies"}, gleipnir: {"owners", "assignments", "members"}}}
	web := httptest.NewServer(w)
	t.Cleanup(web.Close)
	w.url = web.URL
	s := w.server
	s.Set(nodesAt+"one", machine("one", map[string]string{controlPlane: ""}, nil, "v1.35.0", fields{"effect": "NoSchedule"}))
	s.Set(nodesAt+"two", machine("two", nil, nil, "v1.35.0"))
	s.Set(nodesAt+"three", machine("three", nil, nil, "v1.35.0"))
	s.Set(spacesAt+"kube-system/pods/etcd-one", fields{"metadata": fields{"name": "etcd-one"}})
	w.policy(nil)
	for _, rule := range []string{ruleOfRuns, "aviary-namespaces", baseOperator} {
		s.Set(rulesAt+rule, fields{"metadata": fields{"name": rule}, "spec": fields{"failurePolicy": "Fail"}})
		w.bind(rule, fields{})
	}
	s.Set("/apis/apps/v1/namespaces/"+baseSpace+"/deployments/"+baseOperator, fields{"metadata": fields{"name": baseOperator},
		"spec": fields{"template": fields{"spec": fields{"containers": []any{fields{"image": "example.com/system@sha256:a"}}}}}})
	return w
}

func (w *world) bind(rule string, more fields) {
	spec := fields{"policyName": rule, "validationActions": []any{"Deny"}}
	maps.Copy(spec, more)
	w.server.Set(bindsAt+rule, fields{"metadata": fields{"name": rule}, "spec": spec})
}

func (w *world) policy(more fields) {
	spec := fields{"levels": []any{fields{"name": "container"}}, "secrets": "sealed",
		"images": []any{fields{"name": "standard", "reference": "example.com/base@sha256:b", "for": []any{"command"}}}}
	maps.Copy(spec, more)
	w.server.Set(policyAt, fields{"metadata": fields{"name": "aviary"}, "spec": spec, "status": fields{"levels": []any{"container"}}})
}

func (w *world) checker(admin bool) *Checker {
	self := *w.server.Pod().Client
	self.Server, self.Namespace = w.url, home
	clock := testkit.Clock(time.Now())
	c := &Checker{Owners: &owners.Owners{Kube: &self, Self: "controller", Clock: clock}, Space: SpaceOfController, Clock: clock,
		Levels: map[string]string{"normal": "container"}, Pause: time.Millisecond}
	if admin {
		a := self
		c.Admin, c.Space = &a, SpaceOfCommand
		self.As = account(home, "controller")
	}
	return c
}

func answer(w http.ResponseWriter, v any) { _ = json.NewEncoder(w).Encode(v) }

func refused(w http.ResponseWriter, status int, message string) {
	w.WriteHeader(status)
	answer(w, fields{"kind": "Status", "message": message, "reason": "Forbidden"})
}

func (w *world) ServeHTTP(out http.ResponseWriter, r *http.Request) {
	owner := strings.Contains(r.Header.Get("Authorization"), " of gl-")
	var in fields
	if r.Method == "POST" {
		_ = json.NewDecoder(r.Body).Decode(&in)
	}
	switch path := r.URL.Path; {
	case w.rights == nil && r.Header.Get("Impersonate-User") != "" && !strings.HasSuffix(path, "/selfsubjectrulesreviews"):
		refused(out, http.StatusForbidden, "the account may do nothing")
	case path == "/version":
		answer(out, fields{"gitVersion": "v1.35.0"})
	case path == "/apis/"+aviary+"/"+version || path == "/apis/"+gleipnir+"/"+version:
		var all []any
		for _, name := range w.kinds[strings.Split(path, "/")[2]] {
			all = append(all, fields{"name": name})
		}
		if all == nil {
			refused(out, http.StatusNotFound, "")
			return
		}
		answer(out, fields{"resources": all})
	case path == "/openapi/v3/apis/"+aviary+"/"+version:
		answer(out, w.schemas())
	case strings.HasSuffix(path, "/selfsubjectrulesreviews"):
		who, at := "controller", in["spec"].(fields)["namespace"].(string)
		if owner {
			who = "owner"
		}
		if strings.HasPrefix(at, "gl-") {
			at = "gl-"
		}
		rules := []right{{Verbs: []string{"create"}, Groups: []string{"authorization.k8s.io"}, Resources: []string{"selfsubjectaccessreviews", "selfsubjectrulesreviews"}}}
		for what, verbs := range w.rights[who][at] {
			is := want(what)
			one := right{Verbs: strings.Fields(verbs), Groups: []string{is.group}, Resources: []string{is.resource}}
			if is.name != "" {
				one.Names = []string{is.name}
			}
			rules = append(rules, one)
		}
		answer(out, fields{"status": fields{"resourceRules": append(rules, w.more...)}})
	case r.URL.Query().Get("dryRun") == "All":
		w.dry++
		rule := ruleOfOwners
		switch {
		case owner:
			rule = ruleOfRuns
		case r.Header.Get("Impersonate-User") == account(baseSpace, baseOperator):
			rule = map[bool]string{true: "aviary-namespaces", false: baseOperator}[strings.HasSuffix(path, "/namespaces")]
		}
		if w.holds[rule] {
			refused(out, http.StatusUnprocessableEntity, fmt.Sprintf("x is forbidden: ValidatingAdmissionPolicy '%s' with binding '%s' denied request: no", rule, rule))
			return
		}
		answer(out, in)
	default:
		if in != nil {
			b, _ := json.Marshal(in)
			r.Body = http.NoBody
			next := httptest.NewRequestWithContext(r.Context(), "POST", r.URL.Path, strings.NewReader(string(b)))
			next.Header = r.Header
			r = next
		}
		w.server.ServeHTTP(out, r)
		name := strings.TrimPrefix(path, spacesAt)
		if r.Method == "DELETE" && !strings.Contains(name, "/") {
			w.server.Empty(name)
		}
		if pods := spacesAt + networkSpace + "/pods"; r.Method == "POST" && path == pods {
			w.ran(pods, in["metadata"].(fields)["name"].(string))
		}
	}
}

// ran lets a pod of the test of the network have run.
func (w *world) ran(pods, part string) {
	is := w.server.Read(pods + "/" + part)
	phase, one := "Running", fields{"ready": true}
	if part == "asker" {
		phase, one = w.asker, fields{"state": fields{"terminated": fields{"message": w.says}}}
	}
	is["status"] = fields{"phase": phase, "podIP": "198.51.100.7", "containerStatuses": []any{one}}
	w.server.Set(pods+"/"+part, is)
}

func (w *world) schemas() fields {
	all := fields{}
	for kind, paths := range baseFields {
		top := fields{}
		for _, path := range paths {
			if kind+"."+path == w.lacks {
				continue
			}
			first, rest, _ := strings.Cut(path, ".")
			if top[first] == nil {
				top[first] = fields{"properties": fields{}}
			}
			top[first].(fields)["properties"].(fields)[rest] = fields{}
		}
		all[kind] = fields{"properties": top, "x-kubernetes-group-version-kind": []any{fields{"group": aviary, "kind": kind}}}
	}
	return fields{"components": fields{"schemas": all}}
}

func line(r place.Check, name string) place.Line {
	i := slices.IndexFunc(r.Lines, func(l place.Line) bool { return l.Name == name })
	if i < 0 {
		return place.Line{}
	}
	return r.Lines[i]
}

func (w *world) nothingLeft() {
	w.t.Helper()
	for _, name := range w.server.Names() {
		for _, ours := range []string{"gl-", networkSpace, "gleipnir-check"} {
			require.NotContains(w.t, name, ours)
		}
	}
}

func TestCheck_NothingIsMissing(t *testing.T) {
	w := open(t)
	r := w.checker(true).Run(t.Context())
	for _, l := range r.Lines {
		require.Equal(t, place.OK, l.State, "%+v", l)
		require.False(t, l.Warning, "%+v", l)
	}
	require.Len(t, r.Lines, 14)
	require.Nil(t, r.Refused())
	require.Equal(t, []any{[]string{"normal"}, true, place.StoreEtcd}, []any{r.Levels, r.SeparateNodes, r.Store})
	require.Equal(t, 5, w.dry)
	w.nothingLeft()

	inside := w.checker(false).Run(t.Context())
	require.Equal(t, place.NotChecked, line(inside, "network rules").State, "the controller may make no pod")
	inside.Lines = slices.DeleteFunc(inside.Lines, func(l place.Line) bool { return l.Name == "network rules" })
	r.Lines = slices.DeleteFunc(r.Lines, func(l place.Line) bool { return l.Name == "network rules" })
	require.Equal(t, r.Lines, inside.Lines)
	w.nothingLeft()
}

func TestCheck_EachThingThatIsMissing(t *testing.T) {
	gone := func(path string) func(*world) { return func(w *world) { w.server.Set(path, nil) } }
	hook := func(name string, spaces, objects fields) func(*world) {
		return func(w *world) {
			w.server.Set(webhooksAt+name, fields{"metadata": fields{"name": name}, "webhooks": []any{fields{"name": "a", "namespaceSelector": spaces, "objectSelector": objects,
				"rules": []any{fields{"apiGroups": []any{""}, "resources": []any{"pods"}, "operations": []any{"CREATE"}}}}}})
		}
	}
	each := func(key, operator string, values ...any) fields {
		return fields{"matchExpressions": []any{fields{"key": key, "operator": operator, "values": values}}}
	}
	for name, c := range map[string]struct {
		change  func(*world)
		line    string
		state   place.State
		refuses bool
		says    string
	}{
		"our rule":                {func(w *world) { w.holds[ruleOfOwners] = false }, "rule of Gleipnir", place.Missing, true, "lets pass"},
		"the rule for runs":       {func(w *world) { w.holds[ruleOfRuns] = false }, "rule of Aviary for runs", place.Missing, true, "lets pass"},
		"the rule for namespaces": {func(w *world) { w.holds["aviary-namespaces"] = false }, "rules of Aviary", place.Missing, true, "aviary-namespaces lets pass"},
		"the rule for pods":       {func(w *world) { w.holds[baseOperator] = false }, "rules of Aviary", place.Missing, true, "aviary-operator lets pass"},
		"a rule is gone":          {gone(rulesAt + baseOperator), "rules of Aviary", place.Missing, true, "aviary-operator is not there"},
		"a binding is gone":       {gone(bindsAt + baseOperator), "rules of Aviary", place.Missing, true, "aviary-operator is not there"},
		"a rule only warns":       {func(w *world) { w.bind(ruleOfRuns, fields{"validationActions": []any{"Warn"}}) }, "rules of Aviary", place.Missing, true, "aviary-runs does not refuse"},
		"a rule for some":         {func(w *world) { w.bind(ruleOfRuns, fields{"matchResources": fields{"a": "b"}}) }, "rules of Aviary", place.Missing, true, "aviary-runs does not refuse"},
		"a rule that opens": {func(w *world) {
			w.server.Set(rulesAt+ruleOfRuns, fields{"metadata": fields{"name": ruleOfRuns}, "spec": fields{"failurePolicy": "Ignore"}})
		}, "rules of Aviary", place.Missing, true, "aviary-runs does not refuse"},
		"a right of the cluster": {func(w *world) { w.rights["controller"][home]["namespaces"] = "create get" }, "rights of the controller", place.Missing, true, "namespaces (delete)"},
		"a right in the base": {func(w *world) {
			delete(w.rights["controller"][baseSpace], "rbac.authorization.k8s.io/roles aviary-client")
		}, "rights of the controller", place.Missing, true, "roles aviary-client (bind)"},
		"a right too many": {func(w *world) {
			w.more = []right{{Verbs: []string{"get"}, Groups: []string{""}, Resources: []string{"secrets"}}}
		}, "rights of the controller", place.OK, false, "more than it needs: secrets (get)"},
		"certificates for all": {func(w *world) {
			w.more = []right{{Verbs: []string{"get", "list", "watch", "delete"}, Groups: []string{"certificates.k8s.io"}, Resources: []string{"clustertrustbundles"}}}
		}, "rights of the controller", place.OK, false, "more than it needs: certificates.k8s.io/clustertrustbundles (delete)"},
		"every right": {func(w *world) {
			w.more = []right{{Verbs: []string{"*"}, Groups: []string{"*"}, Resources: []string{"*"}}}
		}, "rights of the controller", place.OK, false, "*/* (*)"},
		"the way to the base":     {func(w *world) { delete(w.rights["owner"][baseSpace], "services/proxy relay:session") }, "rights of an owner", place.Missing, true, "services/proxy relay:session (get)"},
		"kinds of Aviary":         {func(w *world) { delete(w.kinds, aviary) }, "kinds", place.Missing, true, "runs.aviary.iraven.io"},
		"kinds of Gleipnir":       {func(w *world) { w.kinds[gleipnir] = []string{"members", "assignments"} }, "kinds", place.Missing, true, "owners.gleipnir.iraven.io"},
		"another Aviary":          {func(w *world) { w.lacks = "Run.spec.requestDigest" }, "kinds", place.Missing, true, "another version and lacks: Run.spec.requestDigest"},
		"one node":                {gone(nodesAt + "three"), "nodes", place.Missing, true, "Set sharedNode"},
		"one node that is shared": {func(w *world) { w.server.Set(nodesAt+"three", nil); w.policy(fields{"sharedNode": true}) }, "nodes", place.OK, false, "at the level normal has no keys"},
		"no node":                 {func(w *world) { w.server.Set(nodesAt+"three", nil); w.server.Set(nodesAt+"two", nil) }, "nodes", place.Missing, true, "No node takes"},
		"network": {func(w *world) {
			w.asker, w.says = "Failed", "aviary-netcheck: this cluster does not enforce NetworkPolicy: port 9002 answered"
		}, "network rules", place.Missing, true, "does not keep rules"},
		"network not proven":       {func(w *world) { w.asker, w.says = "Failed", "nothing is proven" }, "network rules", place.Missing, true, "nothing is proven"},
		"no image for the network": {gone("/apis/apps/v1/namespaces/" + baseSpace + "/deployments/" + baseOperator), "network rules", place.NotChecked, false, "--image"},
		"no standard image":        {func(w *world) { w.policy(fields{"images": []any{}}) }, "images", place.Missing, false, "No image with the name standard"},
		"an image without digest": {func(w *world) {
			w.policy(fields{"images": []any{fields{"name": "standard", "reference": "a:1", "for": []any{"command"}}}})
		}, "images", place.Missing, true, "have no digest: standard"},
		"no keys":                 {func(w *world) { w.policy(fields{"secrets": ""}) }, "keys", place.Missing, false, "takes no keys"},
		"keys from Secrets":       {func(w *world) { w.policy(fields{"secrets": "allow"}) }, "keys", place.NotChecked, false, "the word of the administrator"},
		"Istio for all":           {hook("istio-sidecar-injector", each("istio-injection", "NotIn", "disabled"), nil), "service mesh", place.Missing, true, "istio-sidecar-injector/a"},
		"Istio for marked pods":   {hook("istio-sidecar-injector", each("istio-injection", "DoesNotExist"), each("sidecar.istio.io/inject", "In", "true")), "service mesh", place.OK, false, "Nothing puts"},
		"Istio for marked spaces": {hook("istio-sidecar-injector", fields{"matchLabels": fields{"istio-injection": "enabled"}}, nil), "service mesh", place.OK, false, "Nothing puts"},
		"another webhook":         {hook("some-policies", nil, nil), "service mesh", place.OK, false, "may change the pods of runs: some-policies/a"},
		"a mark on a run": {func(w *world) {
			w.server.Set(spacesAt+"aviary-run-1", fields{"metadata": fields{"name": "aviary-run-1", "labels": fields{aviary + "/managed": "true", "istio.io/dataplane-mode": "ambient"}}})
		}, "service mesh", place.Missing, true, "the mark istio.io/dataplane-mode"},
		"the namespace is another's": {func(w *world) {
			w.server.Set(spacesAt+SpaceOfCommand, fields{"metadata": fields{"name": SpaceOfCommand}})
		}, "rights of an owner", place.Missing, true, "was not made by Gleipnir"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := open(t)
			c.change(w)
			k := w.checker(true)
			if c.line == "rights of an owner" && c.state == place.Missing {
				k.settle = 10 * time.Millisecond
			}
			r := k.Run(t.Context())
			is := line(r, c.line)
			require.Equal(t, []any{c.state, c.refuses}, []any{is.State, is.Refuses}, "%+v", is)
			require.Contains(t, is.Say, c.says)
			require.Equal(t, c.refuses, r.Refused() != nil, "%+v", r.Lines)
		})
	}
}

// Everything that is missing is named in one run, and nothing stays.
func TestCheck_WithoutTheCharts(t *testing.T) {
	w := open(t)
	w.holds, w.kinds, w.rights = nil, nil, nil
	for _, rule := range []string{ruleOfRuns, "aviary-namespaces", baseOperator} {
		w.server.Set(rulesAt+rule, nil)
	}
	w.server.Set(policyAt, nil)
	k := w.checker(true)
	k.settle = time.Millisecond
	r := k.Run(t.Context())
	require.Subset(t, r.Refused(), []string{"kinds", "levels", "images", "keys", "rules of Aviary", "rule of Gleipnir", "rights of the controller", "rights of an owner"})
	for _, l := range r.Lines {
		require.NotContains(t, l.Say, "still there", "nothing was made")
	}
	w.nothingLeft()

	k = w.checker(true)
	k.Before, k.Image = true, "example.com/system@sha256:a"
	r = k.Run(t.Context())
	require.Nil(t, r.Refused())
	require.Equal(t, place.OK, line(r, "network rules").State)
	require.Equal(t, place.NotChecked, line(r, "kinds").State)
}

// A check that was killed left its namespaces. The next one removes them.
func TestCheck_AfterOneThatWasKilled(t *testing.T) {
	w := open(t)
	k := w.checker(true)
	require.NoError(t, k.Owners.Make(t.Context(), k.Space))
	w.server.Set(spacesAt+networkSpace, fields{"metadata": fields{"name": networkSpace, "labels": fields{networkMark: "network"}}})
	require.Nil(t, w.checker(true).Run(t.Context()).Refused())
	w.nothingLeft()

	w.server.Set(spacesAt+networkSpace, fields{"metadata": fields{"name": networkSpace}})
	require.Equal(t, place.NotChecked, line(w.checker(true).Run(t.Context()), "network rules").State)
	require.NotNil(t, w.server.Read(spacesAt+networkSpace), "somebody else made it")
}

// A namespace that is still on its way out is waited for.
func TestCheck_WhileTheLastOneIsGoing(t *testing.T) {
	w := open(t)
	w.server.Set(spacesAt+SpaceOfCommand, fields{"metadata": fields{"name": SpaceOfCommand, "labels": fields{owners.Managed: "true"}, "deletionTimestamp": "2027-01-02T00:00:00Z"}})
	gone := time.AfterFunc(100*time.Millisecond, func() { w.server.Empty(SpaceOfCommand) })
	defer gone.Stop()
	require.Nil(t, w.checker(true).Run(t.Context()).Refused())
	w.nothingLeft()
}

// A cluster that gives no answer is not one that lacks something: its runs go on.
func TestCheck_WithoutAnAnswer(t *testing.T) {
	w := open(t)
	c := w.checker(false)
	c.goneWithin, c.settle = time.Millisecond, time.Millisecond
	c.Owners.Kube.HTTP = &http.Client{Transport: away{}}
	r := c.Run(t.Context())
	require.Nil(t, r.Refused())
	for _, l := range r.Lines {
		if l.Name != "namespace of the check" {
			require.Equal(t, place.NotChecked, l.State, "%+v", l)
		}
	}
}

type away struct{}

func (away) RoundTrip(*http.Request) (*http.Response, error) { return nil, http.ErrHandlerTimeout }

func TestStore(t *testing.T) {
	server := func(name string, notes map[string]string, labels ...string) node {
		n := node{Meta: kube.Meta{Name: name, Labels: map[string]string{controlPlane: "true"}, Annotations: notes}}
		for _, l := range labels {
			n.Meta.Labels[l] = "true"
		}
		n.Status.Info.Kubelet = "v1.35.0+k3s1"
		return n
	}
	plain := server("a", nil)
	plain.Status.Info.Kubelet = "v1.35.0"
	for name, c := range map[string]struct {
		nodes []node
		want  string
	}{
		"k3s with one server":     {[]node{server("a", map[string]string{"k3s.io/node-args": `["server"]`})}, place.StoreKineSQLite},
		"k3s with a database":     {[]node{server("a", map[string]string{"k3s.io/node-args": `["server","--datastore-endpoint","********"]`})}, place.StoreKineOther},
		"k3s with a setting":      {[]node{server("a", map[string]string{"k3s.io/node-env": `{"K3S_DATASTORE_ENDPOINT":"********"}`})}, place.StoreKineOther},
		"k3s with two servers":    {[]node{server("a", nil), server("b", nil)}, place.StoreKineOther},
		"k3s with etcd":           {[]node{server("a", nil, ofEtcd)}, place.StoreEtcd},
		"a control plane unknown": {[]node{plain}, place.StoreUnknown},
		"no control plane":        {[]node{{}}, place.StoreUnknown},
	} {
		w := open(t)
		k := w.checker(true)
		k.nodes = c.nodes
		k.store(t.Context())
		require.Equal(t, c.want, k.out.Store, name)
		require.Equal(t, c.want == place.StoreKineSQLite, line(k.out, "store").Warning, name)
	}
}
