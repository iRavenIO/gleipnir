package check

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/kube"
)

const (
	networkSpace = "gleipnir-network-check"
	networkMark  = gleipnir + "/check"
	partLabel    = gleipnir + "/part"
	// startWithin is how long a pod may take to run, and the program itself ends after four minutes.
	startWithin = 3 * time.Minute
	endWithin   = 5 * time.Minute
)

var (
	netpols     = kube.Kind{Group: "networking.k8s.io", Version: "v1", Plural: "networkpolicies"}
	deployments = kube.Kind{Group: "apps", Version: "v1", Plural: "deployments"}
)

type pod struct {
	Status struct {
		Phase      string `json:"phase"`
		IP         string `json:"podIP"`
		Containers []struct {
			Ready bool `json:"ready"`
			State struct {
				Waiting struct {
					Reason string `json:"reason"`
				} `json:"waiting"`
				Terminated struct {
					Message string `json:"message"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func (p pod) waits() string {
	for _, c := range p.Status.Containers {
		if c.State.Waiting.Reason != "" {
			return " (" + c.State.Waiting.Reason + ")"
		}
	}
	return ""
}

// network tries whether the cluster keeps rules for the network. It runs the program of the base that the chart of the base runs before its
// install: one pod listens on three ports, and another reaches the one that the rules leave open, and not the other two.
func (c *Checker) network(ctx context.Context) {
	const name = "network rules"
	if c.Admin == nil {
		c.not(name, "The controller may make no pod. The chart of Aviary tried it before its install, and `gleipnir check-place` tries it again.")
		return
	}
	image, err := c.imageOfBase(ctx)
	if err != nil {
		c.not(name, "Aviary is not installed. Name its image, which has the program for this, with --image.")
		return
	}
	if err := c.clearNetwork(ctx); err != nil {
		c.not(name, "The namespace %s cannot be removed (%v). Delete it and check again.", networkSpace, err)
		return
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*goneWithin)
		defer cancel()
		if c.clearNetwork(ctx) != nil {
			c.warn("namespace of the check", "The namespace %s is still there. The next check removes it.", networkSpace)
		}
	}()
	space := object("v1", "Namespace", networkSpace, nil)
	space["metadata"].(map[string]any)["labels"] = map[string]string{networkMark: "network", "pod-security.kubernetes.io/enforce": "restricted"}
	if err := c.Admin.CreateKind(ctx, spaces, "", space, nil); err != nil {
		c.unseen(name, err)
		return
	}
	// The listener refuses the second port, and the one that asks may not go to the third.
	for _, in := range []any{
		rule("listener", "Ingress", "from", "asker", 9001, 9003),
		rule("asker", "Egress", "to", "listener", 9001, 9002),
	} {
		if err := c.Admin.CreateKind(ctx, netpols, networkSpace, in, nil); err != nil {
			c.unseen(name, err)
			return
		}
	}
	listener, err := c.runs(ctx, image, "listener", startWithin, func(p pod) bool {
		return p.Status.IP != "" && len(p.Status.Containers) == 1 && p.Status.Containers[0].Ready
	}, "listen")
	if err != nil {
		c.not(name, "The pod that listens does not run: %v.", err)
		return
	}
	asker, err := c.runs(ctx, image, "asker", endWithin, func(p pod) bool { return p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" },
		"check", listener.Status.IP)
	switch {
	case err != nil:
		c.not(name, "The pod that asks does not end: %v.", err)
	case asker.Status.Phase == "Succeeded":
		c.ok(name, "The cluster keeps rules for the network.")
	default:
		said := ""
		for _, s := range asker.Status.Containers {
			said = strings.TrimSpace(s.State.Terminated.Message)
		}
		if strings.Contains(said, "does not enforce") {
			c.refuse(name, "The cluster does not keep rules for the network, so a box could reach everything. Install a network plugin that does.")
			return
		}
		c.refuse(name, "It is not proven that the cluster keeps rules for the network: %s", said)
	}
}

// imageOfBase is the image that has the program.
func (c *Checker) imageOfBase(ctx context.Context) (string, error) {
	if c.Image != "" {
		return c.Image, nil
	}
	var d struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Image string `json:"image"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := c.Admin.GetKind(ctx, deployments, baseSpace, baseOperator, &d); err != nil {
		return "", err
	}
	if len(d.Spec.Template.Spec.Containers) == 0 {
		return "", kube.ErrNotFound
	}
	return d.Spec.Template.Spec.Containers[0].Image, nil
}

// clearNetwork removes the namespace of this test, and returns once it is gone.
func (c *Checker) clearNetwork(ctx context.Context) error {
	var err error
	if c.wait(ctx, cmp.Or(c.goneWithin, goneWithin), func() bool {
		var is struct {
			Meta kube.Meta `json:"metadata"`
		}
		if err = c.Admin.GetKind(ctx, spaces, "", networkSpace, &is); errors.Is(err, kube.ErrNotFound) {
			err = nil
			return true
		}
		if err == nil && is.Meta.Labels[networkMark] == "" {
			err = errors.New("somebody else made it")
			return true
		}
		if err == nil && is.Meta.Deleted == nil {
			err = c.Admin.DeleteKind(ctx, spaces, "", networkSpace, is.Meta.UID)
		}
		return errors.Is(err, kube.ErrRefused)
	}) {
		return err
	}
	return errors.Join(err, errors.New("it is still there"))
}

// rule lets a part of the test speak with the other one on two ports, in one direction, and with nobody else in any.
func rule(part, direction, peers, other string, ports ...int) map[string]any {
	var open []any
	for _, p := range ports {
		open = append(open, map[string]any{"protocol": "TCP", "port": p})
	}
	return object("networking.k8s.io/v1", "NetworkPolicy", part, map[string]any{"spec": map[string]any{
		"podSelector": map[string]any{"matchLabels": map[string]string{partLabel: part}}, "policyTypes": []string{"Ingress", "Egress"},
		strings.ToLower(direction): []any{map[string]any{"ports": open,
			peers: []any{map[string]any{"podSelector": map[string]any{"matchLabels": map[string]string{partLabel: other}}}}}}}})
}

// runs starts a pod of the test and waits until it is as done says.
func (c *Checker) runs(ctx context.Context, image, part string, most time.Duration, done func(pod) bool, args ...string) (p pod, err error) {
	in := object("v1", "Pod", part, map[string]any{"spec": map[string]any{
		"restartPolicy": "Never", "automountServiceAccountToken": false, "enableServiceLinks": false,
		"securityContext": map[string]any{"runAsNonRoot": true, "runAsUser": 10010, "runAsGroup": 10010, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"containers": []any{map[string]any{"name": part, "image": image, "command": append([]string{"/usr/local/bin/aviary-netcheck"}, args...),
			"terminationMessagePolicy": "FallbackToLogsOnError",
			"securityContext": map[string]any{"allowPrivilegeEscalation": false, "privileged": false, "readOnlyRootFilesystem": true,
				"capabilities": map[string]any{"drop": []string{"ALL"}}},
			"resources": map[string]any{"requests": map[string]string{"cpu": "10m", "memory": "16Mi"}, "limits": map[string]string{"memory": "64Mi"}}}}}})
	in["metadata"].(map[string]any)["labels"] = map[string]string{partLabel: part}
	// The account of a new namespace comes a moment after it, and no pod is made before.
	if !c.wait(ctx, cmp.Or(c.settle, settle), func() bool {
		err = c.Admin.CreateKind(ctx, pods, networkSpace, in, nil)
		return err == nil || errors.Is(err, kube.ErrExists)
	}) {
		return p, err
	}
	if !c.wait(ctx, most, func() bool {
		p = pod{}
		return c.Admin.GetKind(ctx, pods, networkSpace, part, &p) == nil && done(p)
	}) {
		return p, errors.New("it took too long" + p.waits())
	}
	return p, nil
}
