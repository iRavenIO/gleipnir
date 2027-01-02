// Package owners keeps a namespace and an account on this cluster for each owner of runs, and acts as that account.
package owners

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
)

const (
	group = "gleipnir.iraven.io"
	// Managed is the label of every namespace that this package makes.
	Managed = group + "/managed"
	// Account is the name of the account in each namespace.
	Account = "owner"

	// The roles that our chart makes, and the one of the base. The chart lets the controller bind these four and no other.
	roleOwner = "gleipnir-owner"
	roleKeys  = "gleipnir-owner-keys"
	roleToken = "gleipnir-owner-token"
	roleBase  = "aviary-client"

	baseNamespace = "aviary-system"
	baseOperator  = "aviary-operator"

	// tokenFor is how long a token holds, the shortest that a cluster gives. Another one is fetched tokenRest before its end, so that no call
	// begins with one that is about to end.
	tokenFor  = 10 * time.Minute
	tokenRest = 2 * time.Minute
	askFor    = 20 * time.Second

	mostSecrets = "100"
	mostRuns    = "5000"
)

var (
	// Kind is that of the objects that show the owners. They belong to no namespace.
	Kind = kube.Kind{Group: group, Version: "v1alpha1", Plural: "owners"}

	namespaces = kube.Kind{Version: "v1", Plural: "namespaces"}
	accounts   = kube.Kind{Version: "v1", Plural: "serviceaccounts"}
	quotas     = kube.Kind{Version: "v1", Plural: "resourcequotas"}
	tokens     = kube.Kind{Version: "v1", Plural: "serviceaccounts/" + Account + "/token"}
	bindings   = kube.Kind{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "rolebindings"}
)

// ErrForeign says that the namespace is there and was not made here.
var ErrForeign = errors.New("owners: the namespace is not one that Gleipnir made")

// Ready is the state of an owner whose namespace has all that it needs.
const Ready = "ready"

var nameForm = regexp.MustCompile(`^gl-[a-z2-7]{20}$`)

// Valid tells whether a name can be that of an owner's namespace.
func Valid(space string) bool { return nameForm.MatchString(space) }

// User is how the cluster calls the account of an owner.
func User(space string) string { return "system:serviceaccount:" + space + ":" + Account }

// Owner shows one owner of runs on this cluster. Its name is that of the namespace, and nothing in it says who the owner is.
type Owner struct {
	APIVersion string    `json:"apiVersion"`
	Kind       string    `json:"kind"`
	Meta       kube.Meta `json:"metadata"`
	Spec       struct{}  `json:"spec"`
	Status     struct {
		State string `json:"state,omitempty"`
	} `json:"status,omitzero"`
}

// Owners makes what the owners need. Kube is the controller's own client, and Self the name of its account in the namespace of Kube.
type Owners struct {
	Kube  *kube.Client
	Self  string
	Clock clock.Clock

	mu  sync.Mutex
	all map[string]*owner
}

type owner struct {
	mu    sync.Mutex
	made  bool
	token string
	until time.Time
}

func (o *Owners) of(space string) *owner {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.all == nil {
		o.all = map[string]*owner{}
	}
	if o.all[space] == nil {
		o.all[space] = &owner{}
	}
	return o.all[space]
}

// Make makes the cluster match the owner whose namespace is space. Each step may be done already, by a call that was cut off or by another
// copy. One process does it once for each owner, until a token is refused or Forget is called.
func (o *Owners) Make(ctx context.Context, space string) error {
	if !Valid(space) {
		return fmt.Errorf("owners: %q is not the name of an owner's namespace", space)
	}
	w := o.of(space)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.made {
		return nil
	}
	if err := o.make(ctx, space); err != nil {
		return err
	}
	w.made = true
	return nil
}

// Forget drops what this process knows of an owner, whose namespace may be gone: the next Make looks at every part again.
func (o *Owners) Forget(space string) {
	w := o.of(space)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.made, w.token = false, ""
}

func (o *Owners) make(ctx context.Context, space string) error {
	// The object comes first, so that an owner whose making was cut off is found again.
	shown := Owner{APIVersion: group + "/" + Kind.Version, Kind: "Owner", Meta: kube.Meta{Name: space}}
	if err := o.create(ctx, Kind, "", shown); err != nil {
		return err
	}
	managed := map[string]string{Managed: "true"}
	if err := o.create(ctx, namespaces, "", object("v1", "Namespace", kube.Meta{Name: space, Labels: managed}, nil)); err != nil {
		return err
	}
	var is struct {
		Meta kube.Meta `json:"metadata"`
	}
	if err := o.Kube.GetKind(ctx, namespaces, "", space, &is); err != nil {
		return err
	}
	if is.Meta.Labels[Managed] != "true" || is.Meta.Deleted != nil {
		return ErrForeign
	}
	self := subject(o.Kube.Namespace, o.Self)
	for _, step := range []struct {
		kind      kube.Kind
		namespace string
		in        any
	}{
		// The bounds come before the account that they hold.
		{quotas, space, object("v1", "ResourceQuota", kube.Meta{Name: Account}, map[string]any{"spec": map[string]any{
			"hard": map[string]string{"count/secrets": mostSecrets, "count/runs.aviary.iraven.io": mostRuns}}})},
		{accounts, space, object("v1", "ServiceAccount", kube.Meta{Name: Account}, map[string]any{"automountServiceAccountToken": false})},
		{bindings, space, bind(roleOwner, "ClusterRole", roleOwner, subject(space, Account))},
		{bindings, space, bind(roleKeys, "ClusterRole", roleKeys, subject(baseNamespace, baseOperator))},
		{bindings, space, bind(roleToken, "ClusterRole", roleToken, self)},
		// The name of the namespace finds this one again when the owner goes.
		{bindings, baseNamespace, bind(space, "Role", roleBase, subject(space, Account))},
	} {
		if err := o.create(ctx, step.kind, step.namespace, step.in); err != nil {
			return err
		}
	}
	return o.Kube.PatchKind(ctx, Kind, "", space, true, map[string]any{"status": map[string]string{"state": Ready}}, nil)
}

func (o *Owners) create(ctx context.Context, k kube.Kind, namespace string, in any) error {
	if err := o.Kube.CreateKind(ctx, k, namespace, in, nil); err != nil && !errors.Is(err, kube.ErrExists) {
		return fmt.Errorf("%s: %w", k.Plural, err)
	}
	return nil
}

// Remove takes away all that Make made for an owner, with everything in the namespace. It can be repeated. The namespace goes some time later.
func (o *Owners) Remove(ctx context.Context, space string) error {
	if !Valid(space) {
		return fmt.Errorf("owners: %q is not the name of an owner's namespace", space)
	}
	o.Forget(space)
	var is struct {
		Meta kube.Meta `json:"metadata"`
	}
	err := o.Kube.GetKind(ctx, namespaces, "", space, &is)
	if err != nil && !errors.Is(err, kube.ErrNotFound) {
		return err
	}
	if err == nil && is.Meta.Labels[Managed] != "true" {
		return ErrForeign
	}
	// The controller may not read a binding. This one has the name of the namespace, and nobody else makes one of that form.
	if err := o.Kube.DeleteKind(ctx, bindings, baseNamespace, space, ""); err != nil {
		return fmt.Errorf("%s: %w", bindings.Plural, err)
	}
	if err == nil && is.Meta.Deleted == nil {
		if err := o.Kube.DeleteKind(ctx, namespaces, "", space, is.Meta.UID); err != nil {
			return fmt.Errorf("%s: %w", namespaces.Plural, err)
		}
	}
	// The object goes last, so that an owner whose end was cut off is found again.
	return o.Kube.DeleteKind(ctx, Kind, "", space, "")
}

// Gone tells whether the namespace of an owner is gone.
func (o *Owners) Gone(ctx context.Context, space string) (bool, error) {
	err := o.Kube.GetKind(ctx, namespaces, "", space, nil)
	if errors.Is(err, kube.ErrNotFound) {
		return true, nil
	}
	return false, err
}

func object(version, kind string, m kube.Meta, more map[string]any) map[string]any {
	out := map[string]any{"apiVersion": version, "kind": kind, "metadata": m}
	for k, v := range more {
		out[k] = v
	}
	return out
}

func subject(namespace, account string) map[string]string {
	return map[string]string{"kind": "ServiceAccount", "namespace": namespace, "name": account}
}

func bind(name, kind, role string, to map[string]string) map[string]any {
	return object(bindings.Group+"/"+bindings.Version, "RoleBinding", kube.Meta{Name: name}, map[string]any{
		"roleRef":  map[string]string{"apiGroup": bindings.Group, "kind": kind, "name": role},
		"subjects": []map[string]string{to}})
}

// As gives the client that acts as the owner of a namespace, in every call. It fetches a token when a call needs one and keeps it in memory
// only. Make comes first.
func (o *Owners) As(space string) *kube.Client {
	c := *o.Kube
	c.Namespace, c.As = space, ""
	if c.Bare != nil {
		c.HTTP = c.Bare
	}
	c.Token = func() (string, error) { return o.token(space) }
	return &c
}

func (o *Owners) token(space string) (string, error) {
	if !Valid(space) {
		return "", fmt.Errorf("owners: %q is not the name of an owner's namespace", space)
	}
	w := o.of(space)
	w.mu.Lock()
	defer w.mu.Unlock()
	asked := o.Clock.Now()
	if w.token != "" && asked.Before(w.until) {
		return w.token, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), askFor)
	defer cancel()
	var out struct {
		Status struct {
			Token string `json:"token"`
		} `json:"status"`
	}
	err := o.Kube.CreateKind(ctx, tokens, space, object("authentication.k8s.io/v1", "TokenRequest", kube.Meta{},
		map[string]any{"spec": map[string]any{"expirationSeconds": int(tokenFor.Seconds())}}), &out)
	if err == nil && out.Status.Token == "" {
		err = errors.New("owners: the cluster gave no token")
	}
	if err != nil {
		w.token = ""
		// Somebody may have taken away what Make made. The next call of it looks at every part again.
		if errors.Is(err, kube.ErrNotFound) || errors.Is(err, kube.ErrRefused) {
			w.made = false
		}
		return "", err
	}
	w.token, w.until = out.Status.Token, asked.Add(tokenFor-tokenRest)
	return w.token, nil
}
