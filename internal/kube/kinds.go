package kube

import (
	"context"
	"errors"
	"net/url"
	"time"
)

// Kind names a kind of object beside the ConfigMap.
type Kind struct{ Group, Version, Plural string }

// Meta are the fields that an object of every kind has.
type Meta struct {
	Name        string            `json:"name"`
	Namespace   string            `json:"namespace,omitempty"`
	UID         string            `json:"uid,omitempty"`
	Version     string            `json:"resourceVersion,omitempty"`
	Created     *time.Time        `json:"creationTimestamp,omitempty"`
	Deleted     *time.Time        `json:"deletionTimestamp,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// path is that of the objects in one namespace, or of those that are in none.
func (k Kind) path(namespace, name string) string {
	at := "/apis/" + k.Group + "/" + k.Version
	if k.Group == "" {
		at = "/api/" + k.Version
	}
	if namespace != "" {
		at += "/namespaces/" + url.PathEscape(namespace)
	}
	at += "/" + k.Plural
	if name != "" {
		at += "/" + url.PathEscape(name)
	}
	return at
}

// The calls below take the namespace with each call, and never that of the client. out may be nil.

func (c *Client) GetKind(ctx context.Context, k Kind, namespace, name string, out any) error {
	return c.send(ctx, "GET", k.path(namespace, name), nil, nil, out)
}

func (c *Client) CreateKind(ctx context.Context, k Kind, namespace string, in, out any) error {
	return c.send(ctx, "POST", k.path(namespace, ""), nil, in, out)
}

// TryKind asks whether an object would be made, and makes none. What a rule of the cluster says against it is a Refusal.
func (c *Client) TryKind(ctx context.Context, k Kind, namespace string, in any) error {
	return c.send(ctx, "POST", k.path(namespace, "")+"?dryRun=All", nil, in, nil)
}

// Read gets what is at a path of the API server that is no object, such as its version.
func (c *Client) Read(ctx context.Context, path string, out any) error {
	return c.send(ctx, "GET", path, nil, nil, out)
}

// PatchKind merges patch into an object, or into its state. A version in the patch is the only one that it changes.
func (c *Client) PatchKind(ctx context.Context, k Kind, namespace, name string, state bool, patch, out any) error {
	at := k.path(namespace, name)
	if state {
		at += "/status"
	}
	return c.send(ctx, "PATCH", at, nil, patch, out)
}

// DeleteKind deletes the object that has the uid, and no other one of its name. Without a uid it is whichever has the name. One that is gone is
// no error.
func (c *Client) DeleteKind(ctx context.Context, k Kind, namespace, name, uid string) error {
	in := map[string]any{"apiVersion": "v1", "kind": "DeleteOptions"}
	if uid != "" {
		in["preconditions"] = map[string]string{"uid": uid}
	}
	err := c.send(ctx, "DELETE", k.path(namespace, name), nil, in, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// ListKind gives the objects of a kind in one namespace, decoded one by one.
func ListKind[T any](ctx context.Context, c *Client, k Kind, namespace string) ([]T, error) {
	var out []T
	for next := ""; ; {
		q := url.Values{"limit": {"50"}}
		if next != "" {
			q.Set("continue", next)
		}
		var page struct {
			Meta struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []T `json:"items"`
		}
		if err := c.send(ctx, "GET", k.path(namespace, "")+"?"+q.Encode(), nil, nil, &page); err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if next = page.Meta.Continue; next == "" {
			return out, nil
		}
	}
}
