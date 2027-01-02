package check

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
)

const (
	baseSpace    = "aviary-system"
	baseOperator = "aviary-operator"
	ruleOfOwners = "gleipnir-namespaces"
	ruleOfRuns   = "aviary-runs"
)

// by tells whether a rule refused a create, and not a missing right or a fault of the object.
func by(err error, rule string) bool {
	var said kube.Refusal
	return errors.As(err, &said) && strings.Contains(said.Message, "ValidatingAdmissionPolicy '"+rule+"'")
}

func account(namespace, name string) string { return "system:serviceaccount:" + namespace + ":" + name }

// try asks for something that a rule must refuse, and gives what is wrong, or an empty text.
func (c *Checker) try(ctx context.Context, as *kube.Client, rule string, k kube.Kind, namespace, what string, in any) (string, error) {
	err := as.TryKind(ctx, k, namespace, in)
	switch {
	case by(err, rule):
		return "", nil
	case err == nil:
		return fmt.Sprintf("the rule %s lets pass %s", rule, what), nil
	case errors.Is(err, kube.ErrDoubt):
		return "", err
	}
	return fmt.Sprintf("the rule %s did not answer to %s", rule, what), nil
}

// rulesOfBase looks at the wall around the operator of the base. By its rights alone it could make any pod in the cluster.
func (c *Checker) rulesOfBase(ctx context.Context) {
	const name = "rules of Aviary"
	var wrong []string
	for _, rule := range []string{ruleOfRuns, "aviary-namespaces", baseOperator} {
		var is struct {
			Spec struct {
				Failure string `json:"failurePolicy"`
			} `json:"spec"`
		}
		var bound struct {
			Spec struct {
				Policy    string   `json:"policyName"`
				Actions   []string `json:"validationActions"`
				Resources any      `json:"matchResources"`
			} `json:"spec"`
		}
		err := c.reader().GetKind(ctx, rules, "", rule, &is)
		if err == nil {
			err = c.reader().GetKind(ctx, ruleBinds, "", rule, &bound)
		}
		switch {
		case errors.Is(err, kube.ErrNotFound):
			wrong = append(wrong, rule+" is not there")
		case err != nil:
			c.unseen(name, err)
			return
		// The API server writes Fail where nothing is set.
		case is.Spec.Failure != "Fail" || bound.Spec.Policy != rule || !slices.Contains(bound.Spec.Actions, "Deny") || bound.Spec.Resources != nil:
			wrong = append(wrong, rule+" does not refuse")
		}
	}
	if c.Admin != nil && wrong == nil {
		operator := *c.Admin
		operator.As = account(baseSpace, baseOperator)
		for _, t := range []struct {
			rule, namespace, what string
			kind                  kube.Kind
			in                    any
		}{
			{"aviary-namespaces", "", "a namespace that is none of a run", spaces, object("v1", "Namespace", "gleipnir-check-refused", nil)},
			{baseOperator, "default", "a pod outside the namespaces of runs", pods, object("v1", "Pod", "gleipnir-check-refused", map[string]any{
				"spec": map[string]any{"containers": []any{map[string]any{"name": "a", "image": "example.com/none"}}}})},
		} {
			found, err := c.try(ctx, &operator, t.rule, t.kind, t.namespace, t.what, t.in)
			if err != nil {
				c.unseen(name, err)
				return
			}
			if found != "" {
				wrong = append(wrong, found)
			}
		}
	}
	if wrong != nil {
		c.refuse(name, "The wall around the operator of Aviary has a hole: %s. Install its chart again.", strings.Join(wrong, "; "))
		return
	}
	c.ok(name, "The rules that hold the operator of Aviary are there and refuse.")
}

// ruleOfOurs tries what our own rule must refuse the controller. made says that the namespace of the check is there.
func (c *Checker) ruleOfOurs(ctx context.Context, name string, made bool) {
	self := c.Owners.Kube
	other := object("v1", "Namespace", "gleipnir-check-refused", nil)
	other["metadata"].(map[string]any)["labels"] = map[string]string{owners.Managed: "true"}
	found, err := c.try(ctx, self, ruleOfOwners, spaces, "", "a namespace of another name", other)
	if err == nil && found == "" && made {
		found, err = c.try(ctx, self, ruleOfOwners, bindings, c.Space, "the right to read Secrets for the controller itself",
			object("rbac.authorization.k8s.io/v1", "RoleBinding", "gleipnir-check-refused", map[string]any{
				"roleRef":  map[string]string{"apiGroup": bindings.Group, "kind": "ClusterRole", "name": "gleipnir-owner-keys"},
				"subjects": []any{map[string]string{"kind": "ServiceAccount", "namespace": self.Namespace, "name": c.Owners.Self}}}))
	}
	switch {
	case err != nil:
		c.unseen(name, err)
	case found != "":
		c.refuse(name, "The controller could write in any namespace: %s. Install the chart of Gleipnir again.", found)
	case !made:
		c.not(name, "It refuses a namespace of another name. The rest needs the namespace of an owner, which could not be made.")
	default:
		c.ok(name, "The rule that holds the controller is there and refuses.")
	}
}

func object(version, kind, name string, more map[string]any) map[string]any {
	out := map[string]any{"apiVersion": version, "kind": kind, "metadata": map[string]any{"name": name}}
	maps.Copy(out, more)
	return out
}

// right is what an account may do in one namespace.
type right struct {
	Verbs     []string `json:"verbs"`
	Groups    []string `json:"apiGroups"`
	Resources []string `json:"resources"`
	Names     []string `json:"resourceNames"`
}

func (r right) covers(w wanted, verb string) bool {
	has := func(all []string, one string) bool { return slices.Contains(all, one) || slices.Contains(all, "*") }
	return has(r.Verbs, verb) && has(r.Groups, w.group) && has(r.Resources, w.resource) && (len(r.Names) == 0 || slices.Contains(r.Names, w.name))
}

// wanted is a kind of owners.Roles: the group, the resource, and the name of one object.
type wanted struct{ group, resource, name string }

func want(what string) (w wanted) {
	w.resource, w.name, _ = strings.Cut(what, " ")
	if group, rest, ok := strings.Cut(w.resource, "/"); ok && strings.Contains(group, ".") {
		w.group, w.resource = group, rest
	}
	return w
}

func (w wanted) String() string {
	return strings.TrimSpace(strings.TrimPrefix(w.group+"/"+w.resource, "/") + " " + w.name)
}

// may asks the cluster what the account of a client may do in a namespace. whole is false when a judge of the cluster does not tell its rights.
func may(ctx context.Context, as *kube.Client, namespace string) (rights []right, whole bool, err error) {
	var out struct {
		Status struct {
			Rules      []right `json:"resourceRules"`
			Incomplete bool    `json:"incomplete"`
		} `json:"status"`
	}
	err = as.CreateKind(ctx, reviews, "", map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectRulesReview",
		"spec": map[string]string{"namespace": namespace}}, &out)
	return out.Status.Rules, !out.Status.Incomplete, err
}

// compare gives the rights that an account lacks, and those that it has beyond.
func compare(has []right, all map[string]string) (lacks, beyond []string) {
	for what, verbs := range all {
		w := want(what)
		var no []string
		for verb := range strings.FieldsSeq(verbs) {
			if !slices.ContainsFunc(has, func(r right) bool { return r.covers(w, verb) }) {
				no = append(no, verb)
			}
		}
		if no != nil {
			lacks = append(lacks, w.String()+" ("+strings.Join(no, ", ")+")")
		}
	}
	allowed := func(w wanted, verb string) bool {
		return slices.Contains(strings.Fields(all[w.String()]), verb) ||
			w.name != "" && slices.Contains(strings.Fields(all[wanted{w.group, w.resource, ""}.String()]), verb)
	}
	for _, r := range has {
		names := r.Names
		if len(names) == 0 {
			names = []string{""}
		}
		for _, group := range r.Groups {
			for _, resource := range r.Resources {
				// Every account may ask what it may do and who it is.
				if (group == "authorization.k8s.io" || group == "authentication.k8s.io") && strings.HasPrefix(resource, "selfsubject") {
					continue
				}
				for _, name := range names {
					w := wanted{group, resource, name}
					var more []string
					for _, verb := range r.Verbs {
						// Kubernetes lets every service account read the certificates that it publishes for all.
						published := group == "certificates.k8s.io" && resource == "clustertrustbundles" && slices.Contains([]string{"get", "list", "watch"}, verb)
						if !published && !allowed(w, verb) {
							more = append(more, verb)
						}
					}
					if more != nil {
						beyond = append(beyond, w.String()+" ("+strings.Join(more, ", ")+")")
					}
				}
			}
		}
	}
	return lacks, beyond
}

func union(all ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range all {
		for k, v := range m {
			out[k] = strings.TrimSpace(out[k] + " " + v)
		}
	}
	return out
}

// told writes the line about the rights of an account.
func (c *Checker) told(name, who string, lacks, beyond []string, whole bool) {
	const most = 25
	short := func(all []string) string {
		all = slices.Compact(slices.Sorted(slices.Values(all)))
		if more := len(all) - most; more > 0 {
			return strings.Join(all[:most], ", ") + fmt.Sprintf(" and %d more", more)
		}
		return strings.Join(all, ", ")
	}
	switch {
	case lacks != nil:
		c.refuse(name, "%s lacks: %s. Install the charts again.", who, short(lacks))
	case beyond != nil:
		c.warn(name, "%s may do more than it needs: %s. Look which binding gives it.", who, short(beyond))
	case !whole:
		c.warn(name, "%s has all rights that it needs. This cluster does not tell all rights, so there can be more.", who)
	default:
		c.ok(name, "%s has the rights that it needs and no more.", who)
	}
}

// rights looks at the account of the controller in each of its namespaces.
func (c *Checker) rights(ctx context.Context) {
	const name = "rights of the controller"
	self := c.Owners.Kube
	all := owners.Rights(self.Namespace)
	var lacks, beyond []string
	whole := true
	for _, at := range []string{self.Namespace, "kube-system", baseSpace} {
		has, told, err := may(ctx, self, at)
		if err != nil {
			c.unseen(name, err)
			return
		}
		no, more := compare(has, union(all[owners.RoleController], all[at+"/"+owners.RoleController]))
		lacks, beyond, whole = append(lacks, no...), append(beyond, more...), whole && told
	}
	c.told(name, "The account "+c.Owners.Self, lacks, beyond, whole)
}

// rightsOfOwner looks at the account of an owner that was just made, and at the one rule of the base that only such an account meets.
func (c *Checker) rightsOfOwner(ctx context.Context, name string) {
	all := owners.Rights(c.Owners.Kube.Namespace)
	as := c.Owners.As(c.Space)
	var lacks, beyond []string
	var whole bool
	var err error
	// The cluster learns of a new binding a moment after it was made.
	c.wait(ctx, cmp.Or(c.settle, settle), func() bool {
		lacks, beyond, whole = nil, nil, true
		for _, at := range []struct {
			as        *kube.Client
			namespace string
			all       map[string]string
		}{
			{as, c.Space, all["gleipnir-owner"]},
			{as, baseSpace, owners.WayToBase()},
			{c.Owners.Kube, c.Space, union(all[owners.RoleController], all["gleipnir-owner-token"])},
		} {
			var has []right
			var told bool
			if has, told, err = may(ctx, at.as, at.namespace); err != nil {
				return false
			}
			no, more := compare(has, at.all)
			lacks, beyond, whole = append(lacks, no...), append(beyond, more...), whole && told
		}
		return lacks == nil
	})
	if err != nil {
		c.unseen(name, err)
		return
	}
	c.told(name, "An owner", lacks, beyond, whole)
	const rule = "rule of Aviary for runs"
	found, err := c.try(ctx, as, ruleOfRuns, runs, c.Space, "a run in the name of somebody else", object(aviary+"/"+version, "Run", "gleipnir-check-refused",
		map[string]any{"spec": map[string]any{"createdBy": "somebody-else", "program": map[string]any{"kind": "command", "argv": []string{"true"}},
			"interaction": "none", "life": "task", "level": "container"}}))
	switch {
	case err != nil:
		c.unseen(rule, err)
	case found != "":
		c.refuse(rule, "Somebody could start a run in the name of an owner: %s. Install the chart of Aviary again.", found)
	default:
		c.ok(rule, "A run in the name of somebody else is refused.")
	}
}
