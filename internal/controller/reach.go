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

// hostOf gives the name of the installation at which the gateway adds the credential. Without TLS a credential would be readable on
// the way, and the base knows no address without a name.
func hostOf(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return "", errors.New("The run reaches the installation only at an address with https.") //nolint:staticcheck // it is the cause of a run
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return "", errors.New("The run reaches the installation only by a name.") //nolint:staticcheck // it is the cause of a run
	}
	return u.Hostname(), nil
}

func reaches(address string) ([]baseSecret, error) {
	host, err := hostOf(address)
	if err != nil {
		return nil, err
	}
	return []baseSecret{{Name: secretName, Use: baseSecretUse{Hosts: []string{host}, Header: "authorization", Format: bearerForm, Variable: tokenVariable}}}, nil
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
			return final(err.Error())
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
		return f.open(ctx, c, a, uid, func() error {
			return f.Base.SendSecrets(ctx, client.Created(id, digest), secrets, map[string][]byte{secretName: []byte(token)})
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
