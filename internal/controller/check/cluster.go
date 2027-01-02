package check

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/place"
)

const controlPlane, ofEtcd = "node-role.kubernetes.io/control-plane", "node-role.kubernetes.io/etcd"

type node struct {
	Meta kube.Meta `json:"metadata"`
	Spec struct {
		Unschedulable bool `json:"unschedulable"`
		Taints        []struct {
			Effect string `json:"effect"`
		} `json:"taints"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
		Info struct {
			Kernel  string `json:"kernelVersion"`
			Runtime string `json:"containerRuntimeVersion"`
			Kubelet string `json:"kubeletVersion"`
		} `json:"nodeInfo"`
	} `json:"status"`
}

// takes tells whether an ordinary pod can go to a node. Neither a box nor a gateway tolerates a taint.
func (n node) takes() bool {
	ready := false
	for _, is := range n.Status.Conditions {
		ready = ready || is.Type == "Ready" && is.Status == "True"
	}
	for _, t := range n.Spec.Taints {
		ready = ready && t.Effect == "PreferNoSchedule"
	}
	return ready && !n.Spec.Unschedulable
}

func (n node) has(label string) bool { _, ok := n.Meta.Labels[label]; return ok }

// machines looks at the versions, and at whether a box and its gateway can have nodes of their own.
func (c *Checker) machines(ctx context.Context) {
	all, err := kube.ListKind[node](ctx, c.reader(), nodes, "")
	if err != nil {
		c.unseen("versions", err)
		c.unseen("nodes", err)
		return
	}
	c.nodes = all
	var server struct {
		Version string `json:"gitVersion"`
	}
	kernels, runtimes := []string{}, []string{}
	for _, n := range all {
		kernels, runtimes = append(kernels, n.Status.Info.Kernel), append(runtimes, n.Status.Info.Runtime)
	}
	if err := c.reader().Read(ctx, "/version", &server); err != nil {
		c.unseen("versions", err)
	} else {
		c.ok("versions", "Kubernetes %s; kernel %s; %s. The cluster does not tell the version of runc.", server.Version, join(kernels), join(runtimes))
	}
	free := 0
	for _, n := range all {
		if n.takes() {
			free++
		}
	}
	p, err := c.base(ctx)
	shared := err == nil && p.Spec.SharedNode
	c.out.SeparateNodes = free > 1 && !shared
	switch {
	case free == 0:
		c.refuse("nodes", "No node takes an ordinary pod. Add one without a taint.")
	case shared:
		c.warn("nodes", "%d of %d nodes take boxes. The policy of Aviary has sharedNode, so a box may share a node with its gateway, and a run at the level normal has no keys.", free, len(all))
	case free == 1 && c.Before:
		c.warn("nodes", "One node takes boxes. Set sharedNode in the policy of Aviary, or add a node. With sharedNode a run at the level normal has no keys.")
	case free == 1:
		c.refuse("nodes", "One node takes boxes, and a box may not share it with its gateway. Set sharedNode in the policy of Aviary, or add a node. With sharedNode a run at the level normal has no keys.")
	default:
		c.ok("nodes", "%d of %d nodes take boxes and gateways.", free, len(all))
	}
}

// base reads the policy of the base once.
func (c *Checker) base(ctx context.Context) (*policy, error) {
	if c.policy != nil {
		return c.policy, nil
	}
	var p policy
	if err := c.reader().GetKind(ctx, policies, "", "aviary", &p); err != nil {
		return nil, err
	}
	c.policy = &p
	return c.policy, nil
}

// k3sStore matches the setting for a database outside the cluster, in what k3s notes of its arguments and its environment.
var k3sStore = regexp.MustCompile(`(?i)datastore-endpoint|K3S_DATASTORE_ENDPOINT`)

// store finds out which database the cluster has.
func (c *Checker) store(ctx context.Context) {
	c.out.Store = place.StoreUnknown
	if c.nodes == nil {
		c.not("store", "It shows in the nodes, which could not be read.")
		return
	}
	var servers []node
	k3s, outside := false, false
	for _, n := range c.nodes {
		if !n.has(controlPlane) && !n.has(ofEtcd) {
			continue
		}
		servers = append(servers, n)
		k3s = k3s || strings.Contains(n.Status.Info.Kubelet, "+k3s")
		outside = outside || k3sStore.MatchString(n.Meta.Annotations["k3s.io/node-args"]+n.Meta.Annotations["k3s.io/node-env"])
		if n.has(ofEtcd) || c.runsEtcd(ctx, n.Meta.Name) {
			c.out.Store = place.StoreEtcd
		}
	}
	switch {
	case c.out.Store == place.StoreEtcd:
	case k3s && (outside || len(servers) > 1):
		c.out.Store = place.StoreKineOther
	case k3s:
		c.out.Store = place.StoreKineSQLite
	}
	switch c.out.Store {
	case place.StoreKineSQLite:
		c.warn("store", "The cluster keeps its objects in SQLite. After a power loss the last writes can be gone, and work of those seconds may run twice. A cluster that is alone may run so. It gets no vote among several.")
	case place.StoreUnknown:
		c.ok("store", "The cluster does not show which database it has.")
	default:
		c.ok("store", "The database of the cluster is %s.", c.out.Store)
	}
}

// runsEtcd tells whether a node has the pod of etcd that kubeadm makes.
func (c *Checker) runsEtcd(ctx context.Context, name string) bool {
	return c.reader().GetKind(ctx, pods, "kube-system", "etcd-"+name, nil) == nil
}

type selector struct {
	Labels map[string]string `json:"matchLabels"`
	Each   []struct {
		Key      string   `json:"key"`
		Operator string   `json:"operator"`
		Values   []string `json:"values"`
	} `json:"matchExpressions"`
}

func (s *selector) matches(labels map[string]string) bool {
	if s == nil {
		return true
	}
	for k, v := range s.Labels {
		if is, ok := labels[k]; !ok || is != v {
			return false
		}
	}
	for _, e := range s.Each {
		is, ok := labels[e.Key]
		in := ok && slices.Contains(e.Values, is)
		if e.Operator == "In" && !in || e.Operator == "NotIn" && in || e.Operator == "Exists" && !ok || e.Operator == "DoesNotExist" && ok {
			return false
		}
	}
	return true
}

type webhook struct {
	Name       string    `json:"name"`
	Namespaces *selector `json:"namespaceSelector"`
	Objects    *selector `json:"objectSelector"`
	Rules      []struct {
		Groups     []string `json:"apiGroups"`
		Resources  []string `json:"resources"`
		Operations []string `json:"operations"`
	} `json:"rules"`
}

// pods tells whether a webhook sees the create of a pod.
func (w webhook) pods() bool {
	has := func(all []string, want ...string) bool {
		return slices.ContainsFunc(want, func(s string) bool { return slices.Contains(all, s) })
	}
	for _, r := range w.Rules {
		if has(r.Groups, "", "*") && has(r.Resources, "pods", "*", "*/*", "pods/*") && has(r.Operations, "CREATE", "*") {
			return true
		}
	}
	return false
}

var (
	meshes = regexp.MustCompile(`(?i)istio|linkerd|kuma|consul`)
	// injected are the labels and annotations by which a mesh takes over the pods of a namespace, when they do not say that it must not.
	injected = regexp.MustCompile(`^(istio-injection|istio\.io/rev|istio\.io/dataplane-mode|linkerd\.io/inject|kuma\.io/sidecar-injection)$`)
	refusing = regexp.MustCompile(`^(disabled|none|false)$`)

	// runSpace and runPod are the labels of the namespace and of the box of a run, as the base makes them.
	runSpace = map[string]string{aviary + "/managed": "true", "pod-security.kubernetes.io/enforce": "privileged",
		"kubernetes.io/metadata.name": "aviary-run-00000000000000000000000000000000"}
	runPod = map[string]string{aviary + "/wall": "machine"}
)

// mesh looks for something that puts a container of its own into the pods of runs. It takes over the network of the pod, and the wall around the
// box is then open or shut without an error.
func (c *Checker) mesh(ctx context.Context) {
	type webhookSet struct {
		Meta     kube.Meta `json:"metadata"`
		Webhooks []webhook `json:"webhooks"`
	}
	all, err := kube.ListKind[webhookSet](ctx, c.reader(), webhooks, "")
	if err != nil {
		c.unseen("service mesh", err)
		return
	}
	var found, other []string
	for _, set := range all {
		for _, w := range set.Webhooks {
			if !w.pods() || !w.Namespaces.matches(runSpace) || !w.Objects.matches(runPod) {
				continue
			}
			if is := set.Meta.Name + "/" + w.Name; meshes.MatchString(is) {
				found = append(found, "the webhook "+is)
			} else {
				other = append(other, is)
			}
		}
	}
	// Only an administrator may list the namespaces.
	if c.Admin != nil {
		live, err := kube.ListKind[struct {
			Meta kube.Meta `json:"metadata"`
		}](ctx, c.Admin, spaces, "")
		if err != nil {
			c.unseen("service mesh", err)
			return
		}
		for _, n := range live {
			if n.Meta.Labels[aviary+"/managed"] != "true" {
				continue
			}
			marks := maps.Clone(n.Meta.Annotations)
			if marks == nil {
				marks = map[string]string{}
			}
			maps.Copy(marks, n.Meta.Labels)
			for k, v := range marks {
				if injected.MatchString(k) && !refusing.MatchString(v) {
					found = append(found, fmt.Sprintf("the mark %s on the namespaces of runs", k))
				}
			}
		}
	}
	switch {
	case found != nil:
		c.refuse("service mesh", "A service mesh takes over the pods of runs: %s. Exclude the namespaces with the label %s/managed from it.", join(found), aviary)
	case other != nil:
		c.warn("service mesh", "No service mesh was found, but this may change the pods of runs: %s. Exclude the namespaces with the label %s/managed from it.", join(other), aviary)
	default:
		c.ok("service mesh", "Nothing puts a container of its own into the pods of runs.")
	}
}

// baseFields are those of the base that Gleipnir writes or reads. A base without them is another version than the one that this release was built with.
var baseFields = map[string][]string{
	"Run": {"spec.createdBy", "spec.program", "spec.interaction", "spec.life", "spec.level", "spec.image", "spec.settings", "spec.inputs", "spec.results",
		"spec.secrets", "spec.requestDigest", "spec.stop", "status.state", "status.end", "status.failure"},
	"RunAccess":     {"spec.createdBy", "spec.run", "spec.publicKey", "spec.role", "spec.validMinutes"},
	"ClusterPolicy": {"spec.levels", "spec.images", "spec.secrets", "status.levels", "status.coreFingerprint", "status.maxRuns"},
}

type schema struct {
	Properties map[string]schema `json:"properties"`
	AllOf      []schema          `json:"allOf"`
	Is         []struct {
		Group string `json:"group"`
		Kind  string `json:"kind"`
	} `json:"x-kubernetes-group-version-kind"`
}

func (s schema) has(path string) bool {
	first, rest, more := strings.Cut(path, ".")
	p, ok := s.Properties[first]
	return ok && (!more || p.has(rest))
}

// kinds looks whether the kinds of both charts are there, and whether those of the base have what Gleipnir uses.
func (c *Checker) kinds(ctx context.Context) {
	var lacks []string
	for group, want := range map[string][]string{aviary: {"runs", "runaccesses", "clusterpolicies"}, gleipnir: {"owners", "assignments", "members"}} {
		var has struct {
			Resources []struct {
				Name string `json:"name"`
			} `json:"resources"`
		}
		if err := c.reader().Read(ctx, "/apis/"+group+"/"+version, &has); err != nil && !errors.Is(err, kube.ErrNotFound) {
			c.unseen("kinds", err)
			return
		}
		for _, name := range want {
			if !slices.ContainsFunc(has.Resources, func(r struct {
				Name string `json:"name"`
			}) bool {
				return r.Name == name
			}) {
				lacks = append(lacks, name+"."+group)
			}
		}
	}
	if lacks != nil {
		c.refuse("kinds", "Kinds are not there: %s. Install the chart of Aviary, then that of Gleipnir.", join(lacks))
		return
	}
	var doc struct {
		Components struct {
			Schemas map[string]schema `json:"schemas"`
		} `json:"components"`
	}
	if err := c.reader().Read(ctx, "/openapi/v3/apis/"+aviary+"/"+version, &doc); err != nil {
		c.unseen("kinds", err)
		return
	}
	for kind, want := range baseFields {
		found := schema{}
		for _, s := range doc.Components.Schemas {
			for _, is := range s.Is {
				if is.Group == aviary && is.Kind == kind {
					found = s
				}
			}
		}
		for _, path := range want {
			if !found.has(path) {
				lacks = append(lacks, kind+"."+path)
			}
		}
	}
	if lacks != nil {
		c.refuse("kinds", "The Aviary of this cluster is of another version and lacks: %s. Install the version that the README of Gleipnir names.", join(lacks))
		return
	}
	c.ok("kinds", "The kinds of Aviary and of Gleipnir are there.")
}

// offer looks at what the policy of the base offers: levels, images and keys.
func (c *Checker) offer(ctx context.Context) {
	p, err := c.base(ctx)
	if errors.Is(err, kube.ErrNotFound) {
		for _, name := range []string{"levels", "images", "keys"} {
			c.refuse(name, "The policy of Aviary is not there. Its chart makes it.")
		}
		return
	}
	if err != nil {
		for _, name := range []string{"levels", "images", "keys"} {
			c.unseen(name, err)
		}
		return
	}
	for level, base := range c.Levels {
		if slices.Contains(p.Status.Levels, base) {
			c.out.Levels = append(c.out.Levels, level)
		}
	}
	slices.Sort(c.out.Levels)
	if !slices.Contains(c.out.Levels, domain.LevelNormal) {
		c.refuse("levels", "The policy of Aviary does not offer the level container, which every place needs for the level normal.")
	} else {
		say := ""
		if !slices.Contains(c.out.Levels, domain.LevelIsolated) {
			say = " For isolated a cluster needs a RuntimeClass for Kata Containers 4.5.0 or newer, and a release of Gleipnir that uses it."
		}
		c.ok("levels", "This place has: %s.%s", strings.Join(c.out.Levels, ", "), say)
	}
	var loose, images []string
	for _, i := range p.Spec.Images {
		switch {
		case !slices.Contains(i.For, "command") || !domain.ImageAllowed(i.Name):
		case !strings.Contains(i.Reference, "@sha256:"):
			loose = append(loose, i.Name)
		default:
			images = append(images, i.Name)
		}
	}
	switch {
	case loose != nil:
		c.refuse("images", "Images have no digest: %s. Write each with @sha256: in the policy of Aviary.", join(loose))
	case !slices.Contains(images, domain.ImageStandard):
		c.missing("images", "No image with the name %s is offered for commands, so a run must name its image. The policy of Aviary has the images.", domain.ImageStandard)
	default:
		c.ok("images", "%d images are offered for commands, each with a digest, and %s is one of them.", len(images), domain.ImageStandard)
	}
	switch p.Spec.Secrets {
	case "sealed":
		c.ok("keys", "A run takes keys that were sealed for its gateway. No key lies in a Secret.")
	case "allow":
		c.not("keys", "The policy of Aviary takes keys from Secrets. That Secrets are encrypted at rest, and that the audit log writes no values, is the word of the administrator. Nothing here can prove it.")
	default:
		c.missing("keys", "This place takes no keys. Write secrets: sealed into the policy of Aviary, or allow when Secrets are encrypted at rest and the audit log writes no values.")
	}
}
