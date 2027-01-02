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
	Paths           []string `json:"paths,omitempty"`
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

// equipped tells whether the gateway of a run gets anything to put into its calls.
func (s AssignmentSpec) equipped() bool { return s.Installation != "" || len(s.Keys) > 0 }

// reaches gives the secrets of a run, and the rules that open the ways to their hosts: that of its credential at the installation, and
// those of its keys.
func reaches(s AssignmentSpec) (secrets []baseSecret, rules []baseRule, err error) {
	if s.Installation != "" {
		host, err := hostOf(s.Installation)
		if err != nil {
			return nil, nil, err
		}
		secrets = append(secrets, baseSecret{secretName, baseSecretUse{[]string{host}, "authorization", bearerForm, tokenVariable}})
		rules = append(rules, baseRule{ID: secretName, Host: host, Methods: []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}, MaxRequestBytes: mostBody})
	}
	for _, k := range s.Keys {
		secrets = append(secrets, baseSecret{k.Name, baseSecretUse{[]string{k.Host}, k.Header, k.Prefix + "{secret}", k.Variable}})
		rules = append(rules, baseRule{ID: k.Name, Host: k.Host, Methods: k.Methods, Paths: k.Paths, MaxRequestBytes: mostBody})
	}
	return secrets, rules, nil
}

// values gives what the gateway of a run puts into its calls, by the names of the secrets. It is kept nowhere.
func (f *Files) values(ctx context.Context, s AssignmentSpec) (map[string][]byte, error) {
	out := map[string][]byte{}
	if s.Installation != "" {
		token, err := f.API.credential(ctx, s.Run, s.Number)
		switch code(err) {
		case "credential_ended", "scopes_refused":
			return nil, final("credential_ended: the credential of the run could not be renewed before its program began.")
		}
		if err != nil {
			return nil, err
		}
		out[secretName] = []byte(token)
	}
	if len(s.Keys) == 0 {
		return out, nil
	}
	keys, err := f.API.keys(ctx, s.Run, s.Number)
	if code(err) == "keys_ended" {
		return nil, final("keys_ended: the run that gave the keys ended before the program of this one began.")
	}
	if err != nil {
		return nil, err
	}
	for name, value := range keys {
		out[name] = []byte(value)
	}
	return out, nil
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
		named, _, err := reaches(a.Spec)
		if err != nil {
			return err
		}
		values, err := f.values(ctx, a.Spec)
		if err != nil {
			return err
		}
		secrets := make([]client.Secret, len(named))
		for i, s := range named {
			secrets[i] = client.Secret{Name: s.Name, Use: client.SecretUse{Hosts: s.Use.Hosts, Header: s.Use.Header, Format: s.Use.Format, Variable: s.Use.Variable}}
		}
		return f.open(ctx, c, a, uid, func(b Base) error {
			return b.SendSecrets(ctx, client.Created(id, digest), secrets, values)
		})
	})
	if !done || err == nil {
		return ""
	}
	var stays final
	if errors.As(err, &stays) {
		return err.Error()
	}
	return "The credential or the keys of the run could not be brought to its gateway."
}
