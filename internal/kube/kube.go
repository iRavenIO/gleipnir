// Package kube reads and writes the ConfigMaps of one namespace, and objects of other kinds, through the API server of a cluster.
package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Label is on every object that this package creates, with the kind of the object as its value.
const Label = "gleipnir.iraven.io/log"

var (
	ErrNotFound = errors.New("kube: there is no such object")
	ErrExists   = errors.New("kube: the object exists")
	// ErrChanged says that the object is not the version that the call names.
	ErrChanged = errors.New("kube: the object was changed")
	// ErrRefused says that the API server took the call and will not do it.
	ErrRefused = errors.New("kube: the call was refused")
	// ErrDoubt says that nobody knows whether the call was done.
	ErrDoubt = errors.New("kube: no answer")
)

// Object is a ConfigMap with one value.
type Object struct {
	Name, Kind string
	// Version is that of the API server. Update and Remove do nothing to another one.
	Version string
	// Made is the time of the API server.
	Made time.Time
	Data []byte
	// Fixed objects can be deleted but never changed.
	Fixed bool
}

type Client struct {
	// Server is the address of the API server.
	Server, Namespace string
	HTTP              *http.Client
	// Authority is the certificate that vouches for the server, for a connection that is not made here.
	Authority []byte
	// Token gives the credential for one call: that of a pod changes while it runs.
	Token func() (string, error)
	// As is the account for which an administrator speaks, or empty. Bare is the connection without the certificate of an administrator, for a
	// call with the token of somebody else. Nil: HTTP has none.
	As   string
	Bare *http.Client
}

// Refusal is the word of the API server when it took a call and will not do it. What it says can hold parts of the object.
type Refusal struct {
	Status  int
	Message string
}

func (r Refusal) Error() string { return fmt.Sprintf("%v: status %d", ErrRefused, r.Status) }

func (r Refusal) Unwrap() error { return ErrRefused }

const value = "value"

type meta struct {
	Name            string            `json:"name"`
	Labels          map[string]string `json:"labels,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Created         *time.Time        `json:"creationTimestamp,omitempty"`
}

type configMap struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Meta       meta              `json:"metadata"`
	Immutable  bool              `json:"immutable,omitempty"`
	Binary     map[string][]byte `json:"binaryData,omitempty"`
}

func (m configMap) object() Object {
	o := Object{Name: m.Meta.Name, Kind: m.Meta.Labels[Label], Version: m.Meta.ResourceVersion, Data: m.Binary[value], Fixed: m.Immutable}
	if m.Meta.Created != nil {
		o.Made = *m.Meta.Created
	}
	return o
}

func (o Object) configMap() configMap {
	return configMap{APIVersion: "v1", Kind: "ConfigMap", Immutable: o.Fixed, Binary: map[string][]byte{value: o.Data},
		Meta: meta{Name: o.Name, Labels: map[string]string{Label: o.Kind}, ResourceVersion: o.Version}}
}

// Get reads what the database of the cluster holds now, not a copy that is a little older.
func (c *Client) Get(ctx context.Context, name string) (Object, error) {
	var m configMap
	err := c.call(ctx, "GET", name, nil, nil, &m)
	return m.object(), err
}

func (c *Client) Create(ctx context.Context, o Object) (Object, error) {
	o.Version = ""
	var m configMap
	err := c.call(ctx, "POST", "", nil, o.configMap(), &m)
	return m.object(), err
}

// Update replaces the version that o names.
func (c *Client) Update(ctx context.Context, o Object) (Object, error) {
	if o.Version == "" {
		return Object{}, fmt.Errorf("%w: an update without a version", ErrRefused)
	}
	var m configMap
	err := c.call(ctx, "PUT", o.Name, nil, o.configMap(), &m)
	return m.object(), err
}

// Delete removes an object. One that is gone is no error.
func (c *Client) Delete(ctx context.Context, name string) error { return c.Remove(ctx, name, "") }

// Remove deletes one version of an object.
func (c *Client) Remove(ctx context.Context, name, version string) error {
	body := map[string]any{"apiVersion": "v1", "kind": "DeleteOptions"}
	if version != "" {
		body["preconditions"] = map[string]string{"resourceVersion": version}
	}
	err := c.call(ctx, "DELETE", name, nil, body, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// List gives the objects of a kind without their data.
func (c *Client) List(ctx context.Context, kind string) ([]Object, error) {
	var out []Object
	q := url.Values{"labelSelector": {Label + "=" + kind}, "limit": {"500"}}
	for {
		var page struct {
			Meta struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []configMap `json:"items"`
		}
		if err := c.call(ctx, "GET", "", q, nil, &page); err != nil {
			return nil, err
		}
		for _, m := range page.Items {
			out = append(out, m.object())
		}
		if page.Meta.Continue == "" {
			return out, nil
		}
		q.Set("continue", page.Meta.Continue)
	}
}

func (c *Client) call(ctx context.Context, method, name string, q url.Values, in, out any) error {
	at := "/api/v1/namespaces/" + url.PathEscape(c.Namespace) + "/configmaps"
	if name != "" {
		at += "/" + url.PathEscape(name)
	}
	return c.send(ctx, method, at, q, in, out)
}

func (c *Client) send(ctx context.Context, method, at string, q url.Values, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	if q != nil {
		at += "?" + q.Encode()
	}
	r, err := http.NewRequestWithContext(ctx, method, c.Server+at, body)
	if err != nil {
		return err
	}
	token, err := c.Token()
	if err != nil {
		return fmt.Errorf("%w: the credential cannot be read", ErrRefused)
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if c.As != "" {
		r.Header.Set("Impersonate-User", c.As)
	}
	r.Header.Set("Content-Type", "application/json")
	if method == "PATCH" {
		r.Header.Set("Content-Type", "application/merge-patch+json")
	}
	r.Header.Set("Accept", "application/json")
	if q != nil {
		r.Header.Set("Accept", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json")
	}
	res, err := c.HTTP.Do(r)
	if err != nil {
		return ErrDoubt
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return ErrDoubt
	}
	switch {
	case res.StatusCode == http.StatusNotFound:
		return ErrNotFound
	case res.StatusCode == http.StatusConflict:
		var status struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(b, &status)
		if status.Reason == "AlreadyExists" {
			return ErrExists
		}
		return ErrChanged
	case res.StatusCode >= 500 || res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusRequestTimeout:
		return fmt.Errorf("%w: status %d", ErrDoubt, res.StatusCode)
	case res.StatusCode >= 300:
		var status struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(b, &status)
		return Refusal{res.StatusCode, status.Message}
	case out == nil:
		return nil
	}
	if err := json.Unmarshal(b, out); err != nil {
		return ErrDoubt
	}
	return nil
}
