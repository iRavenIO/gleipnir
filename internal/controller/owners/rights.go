package owners

// Roles gives the rights of each role: the kind with its group, with a name behind it if the right is for one object, and what may be done.
type Roles map[string]map[string]string

// RoleController is the name of the controller's own roles: one for the whole cluster, one in its namespace and one in that of the base.
const RoleController = "gleipnir-controller"

// Rights are all that our chart gives in an installation whose controller stands in the namespace home. A test holds the chart against them.
func Rights(home string) Roles {
	const (
		ours  = "create get list watch update patch delete"
		rbac  = "rbac.authorization.k8s.io/"
		rules = "admissionregistration.k8s.io/"
	)
	return Roles{
		RoleController: {
			"gleipnir.iraven.io/owners": ours, "gleipnir.iraven.io/owners/status": ours,
			"gleipnir.iraven.io/assignments": ours, "gleipnir.iraven.io/assignments/status": ours,
			"aviary.iraven.io/clusterpolicies":                            "get list",
			"namespaces":                                                  "create get delete",
			"serviceaccounts":                                             "create",
			"resourcequotas":                                              "create",
			rbac + "rolebindings":                                         "create delete",
			rbac + "clusterroles " + roleOwner:                            "bind",
			rbac + "clusterroles " + roleKeys:                             "bind",
			rbac + "clusterroles " + roleToken:                            "bind",
			"nodes":                                                       "list",
			rules + "mutatingwebhookconfigurations":                       "list",
			rules + "validatingadmissionpolicies aviary-runs":             "get",
			rules + "validatingadmissionpolicies aviary-namespaces":       "get",
			rules + "validatingadmissionpolicies aviary-operator":         "get",
			rules + "validatingadmissionpolicybindings aviary-runs":       "get",
			rules + "validatingadmissionpolicybindings aviary-namespaces": "get",
			rules + "validatingadmissionpolicybindings aviary-operator":   "get",
		},
		"kube-system/" + RoleController:      {"pods": "get"},
		baseNamespace + "/" + RoleController: {rbac + "roles " + roleBase: "bind"},
		home + "/" + RoleController: {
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
	}
}

// WayToBase are the rights of an owner in the namespace of the base. The chart of the base gives them.
func WayToBase() map[string]string {
	return map[string]string{"services/proxy relay:session": "get", "aviary.iraven.io/runaccesses": "create"}
}
