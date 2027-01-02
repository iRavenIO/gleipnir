package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"

	"github.com/iRavenIO/aviary/go/client"
)

const (
	// secretName is the credential of a run among the secrets of the base.
	secretName = "installation"
	bearerForm = "Bearer {secret}"
	// The placeholder in it says to a program where a token would be, and never what it is.
	tokenVariable = "ODIN_TOKEN"
)

// baseSecret names a secret that the gateway of a run adds to calls to some hosts. It never has the value.
type baseSecret struct {
	Name string        `json:"name"`
	Use  baseSecretUse `json:"use"`
}

type baseSecretUse struct {
	Hosts    []string `json:"hosts"`
	Header   string   `json:"header"`
	Format   string   `json:"format"`
	Variable string   `json:"variable"`
}

// baseRule opens one host to a run. A run on a cluster reaches nothing that no rule names.
type baseRule struct {
	ID              string   `json:"id"`
	Host            string   `json:"host"`
	Methods         []string `json:"methods"`
	MaxRequestBytes int64    `json:"maxRequestBytes"`
}

// mostBody is the most that a rule of the base takes.
const mostBody = 1 << 30

// hostOf gives the name of the installation at which the gateway adds the credential. Without TLS a credential would be readable on
// the way, and the base adds one only at a name and on the port of https.
func hostOf(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return "", final("The run reaches the installation only at an address with https.")
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return "", final("The run reaches the installation only by a name.")
	}
	if p := u.Port(); p != "" && p != "443" {
		return "", final("The run reaches the installation only on port 443.")
	}
	return u.Hostname(), nil
}

// reaches gives the secret of a run at the installation, and the rule that opens the way there.
func reaches(address string) ([]baseSecret, []baseRule, error) {
	host, err := hostOf(address)
	if err != nil {
		return nil, nil, err
	}
	rule := baseRule{ID: secretName, Host: host, Methods: []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}, MaxRequestBytes: mostBody}
	return []baseSecret{{Name: secretName, Use: baseSecretUse{Hosts: []string{host}, Header: "authorization", Format: bearerForm, Variable: tokenVariable}}}, []baseRule{rule}, nil
}

// digestOf stands for the request of a run that the controller makes.
func digestOf(s baseSpec) (string, error) {
	s.RequestDigest = ""
	b, err := json.Marshal(s)
	return client.Digest(b), err
}

// Equip is part of Carrier.
func (f *Files) Equip(a Assignment, uid, id, digest string) string {
	done, err := f.do(a.Spec.Run, "credential", bringWithin, false, func(ctx context.Context, c *carried) error {
		host, err := hostOf(a.Spec.Installation)
		if err != nil {
			return err
		}
		token, err := f.API.credential(ctx, a.Spec.Run, a.Spec.Number)
		switch code(err) {
		case "credential_ended", "scopes_refused":
			return final("credential_ended: the credential of the run could not be renewed before its program began.")
		}
		if err != nil {
			return err
		}
		secrets := []client.Secret{{Name: secretName, Use: client.SecretUse{Hosts: []string{host}, Header: "authorization", Format: bearerForm, Variable: tokenVariable}}}
		return f.open(ctx, c, a, uid, func(b Base) error {
			return b.SendSecrets(ctx, client.Created(id, digest), secrets, map[string][]byte{secretName: []byte(token)})
		})
	})
	if !done || err == nil {
		return ""
	}
	var stays final
	if errors.As(err, &stays) {
		return err.Error()
	}
	return "The credential of the run could not be brought to its gateway."
}
