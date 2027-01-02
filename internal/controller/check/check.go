// Package check finds out what a cluster can do for Gleipnir, and names all that is missing at once.
package check

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/odin/pkg/clock"
)

// The namespaces that a check makes and removes. Each place from which one runs has its own, and a later check removes what an earlier one
// that was cut off left. They have the form of an owner's namespace; no owner has these.
const (
	SpaceOfController = "gl-thecheckofthecontrol"
	SpaceOfCommand    = "gl-thecheckofthecommand"
)

const (
	aviary     = "aviary.iraven.io"
	gleipnir   = "gleipnir.iraven.io"
	version    = "v1alpha1"
	goneWithin = 2 * time.Minute
	// settle is how long a right may take until the cluster knows it, after its binding was made.
	settle = 15 * time.Second
)

var (
	nodes     = kube.Kind{Version: "v1", Plural: "nodes"}
	pods      = kube.Kind{Version: "v1", Plural: "pods"}
	spaces    = kube.Kind{Version: "v1", Plural: "namespaces"}
	bindings  = kube.Kind{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "rolebindings"}
	policies  = kube.Kind{Group: aviary, Version: version, Plural: "clusterpolicies"}
	runs      = kube.Kind{Group: aviary, Version: version, Plural: "runs"}
	webhooks  = kube.Kind{Group: admission, Version: "v1", Plural: "mutatingwebhookconfigurations"}
	rules     = kube.Kind{Group: admission, Version: "v1", Plural: "validatingadmissionpolicies"}
	ruleBinds = kube.Kind{Group: admission, Version: "v1", Plural: "validatingadmissionpolicybindings"}
	reviews   = kube.Kind{Group: "authorization.k8s.io", Version: "v1", Plural: "selfsubjectrulesreviews"}
)

const admission = "admissionregistration.k8s.io"

// Checker looks at one cluster.
type Checker struct {
	// Owners acts as the controller, whose account and namespace it names.
	Owners *owners.Owners
	// Admin is an administrator of the cluster, or nil where the controller itself looks. Without one the network is not tried.
	Admin *kube.Client
	// Space is the namespace that this check makes and removes.
	Space string
	Clock clock.Clock
	// Levels are the names that the base has for the levels of runs.
	Levels map[string]string
	// Before says that the charts are not installed yet, so that only what the cluster itself must bring is looked at.
	Before bool
	// Image is that of the base's system, which has the program that tries the network. Empty: that of the installed operator.
	Image string
	// Pause is the time between two looks at something that takes a while.
	Pause time.Duration

	// goneWithin and settle are other times than the usual ones, for a test.
	goneWithin, settle time.Duration

	out    place.Check
	policy *policy
	nodes  []node
}

// policy is what the base says of itself.
type policy struct {
	Spec struct {
		Levels []struct {
			Name string `json:"name"`
		} `json:"levels"`
		Images []struct {
			Name      string   `json:"name"`
			Reference string   `json:"reference"`
			For       []string `json:"for"`
		} `json:"images"`
		Secrets    string `json:"secrets"`
		SharedNode bool   `json:"sharedNode"`
	} `json:"spec"`
	Status struct {
		Levels []string `json:"levels"`
	} `json:"status"`
}

func (c *Checker) say(name string, state place.State, format string, a ...any) *place.Line {
	c.out.Lines = append(c.out.Lines, place.Line{Name: name, State: state, Say: fmt.Sprintf(format, a...)})
	return &c.out.Lines[len(c.out.Lines)-1]
}

func (c *Checker) ok(name, format string, a ...any) { c.say(name, place.OK, format, a...) }

func (c *Checker) warn(name, format string, a ...any) {
	c.say(name, place.OK, format, a...).Warning = true
}

func (c *Checker) missing(name, format string, a ...any) { c.say(name, place.Missing, format, a...) }

func (c *Checker) refuse(name, format string, a ...any) {
	c.say(name, place.Missing, format, a...).Refuses = true
}

func (c *Checker) not(name, format string, a ...any) { c.say(name, place.NotChecked, format, a...) }

// unseen is the line for something that could not be read. That the right is missing is a line of its own.
func (c *Checker) unseen(name string, err error) {
	if errors.Is(err, kube.ErrRefused) {
		c.not(name, "The account of this check may not read it.")
		return
	}
	c.not(name, "The cluster gave no answer. Check again.")
}

// Run looks at everything and gives the result. A fault of one line keeps no other from being looked at.
func (c *Checker) Run(ctx context.Context) place.Check {
	c.out = place.Check{At: c.Clock.Now().UTC().Truncate(time.Second), Levels: []string{}, Store: place.StoreUnknown, Lines: []place.Line{}}
	c.policy, c.nodes = nil, nil
	c.machines(ctx)
	c.store(ctx)
	c.mesh(ctx)
	c.network(ctx)
	if c.Before {
		for _, name := range []string{"kinds", "levels", "images", "keys", "rules of Aviary", "rule of Gleipnir", "rights of the controller", "rights of an owner"} {
			c.not(name, "It comes with the charts. Check again after the install.")
		}
		return c.out
	}
	c.kinds(ctx)
	c.offer(ctx)
	c.rulesOfBase(ctx)
	c.rights(ctx)
	c.owner(ctx)
	return c.out
}

// reader is who reads what anybody with the right may read.
func (c *Checker) reader() *kube.Client {
	if c.Admin != nil {
		return c.Admin
	}
	return c.Owners.Kube
}

func (c *Checker) wait(ctx context.Context, most time.Duration, done func() bool) bool {
	for end := time.Now().Add(most); ; {
		if done() {
			return true
		}
		if ctx.Err() != nil || !time.Now().Before(end) {
			return false
		}
		select {
		case <-ctx.Done():
		case <-time.After(c.Pause):
		}
	}
}

// clear removes the namespace of this check, and returns once it is gone.
func (c *Checker) clear(ctx context.Context) error {
	var err error
	if c.wait(ctx, cmp.Or(c.goneWithin, goneWithin), func() bool {
		if err = c.Owners.Remove(ctx, c.Space); err != nil {
			return errors.Is(err, owners.ErrForeign) || errors.Is(err, kube.ErrRefused)
		}
		var gone bool
		gone, err = c.Owners.Gone(ctx, c.Space)
		return gone
	}) {
		return err
	}
	return errors.Join(err, errors.New("the namespace is still there"))
}

// owner makes an owner as the controller does for the first run of somebody, and looks at what it got.
func (c *Checker) owner(ctx context.Context) {
	const rule, name = "rule of Gleipnir", "rights of an owner"
	err := c.clear(ctx)
	tried := err == nil
	if tried {
		err = c.Owners.Make(ctx, c.Space)
	}
	defer func() {
		// What is left is removed also when the check itself was told to end.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*goneWithin)
		defer cancel()
		// An account that may not remove anything was not let make anything either.
		if c.clear(ctx) != nil && tried {
			c.warn("namespace of the check", "The namespace %s is still there. The next check removes it.", c.Space)
		}
	}()
	c.ruleOfOurs(ctx, rule, err == nil)
	switch {
	case errors.Is(err, owners.ErrForeign):
		c.refuse(name, "The namespace %s was not made by Gleipnir. Delete it and check again.", c.Space)
	case errors.Is(err, kube.ErrDoubt):
		c.unseen(name, err)
	case err != nil:
		c.refuse(name, "The controller cannot make the namespace of an owner (%v). The lines above say what it lacks.", err)
	default:
		c.rightsOfOwner(ctx, name)
	}
}

func join(all []string) string {
	all = slices.Clone(all)
	slices.Sort(all)
	return strings.Join(slices.Compact(all), ", ")
}
