package kube

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// what the server was told last.
type heard struct {
	token, as string
	cert      bool
}

func secured(t *testing.T) (*httptest.Server, string, *heard) {
	t.Helper()
	h := &heard{}
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*h = heard{r.Header.Get("Authorization"), r.Header.Get("Impersonate-User"), len(r.TLS.PeerCertificates) > 0}
		_ = json.NewEncoder(w).Encode(map[string]string{"a": "b"})
	}))
	s.TLS = &tls.Config{ClientAuth: tls.RequestClientCert, MinVersion: tls.VersionTLS12}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s, base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})), h
}

func config(t *testing.T, cluster, user string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	text := "current-context: here\ncontexts: [{name: here, context: {cluster: a, user: b}}, {name: half, context: {cluster: a, user: c}}]\n" +
		"clusters: [{name: a, cluster: " + cluster + "}]\nusers: [{name: b, user: " + user + "}]\n"
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
	return path
}

func TestFromFile(t *testing.T) {
	s, authority, h := secured(t)
	cluster := `{server: "` + s.URL + `", certificate-authority-data: ` + authority + `}`
	dir := t.TempDir()
	plugin := filepath.Join(dir, "login")
	require.NoError(t, os.WriteFile(plugin, []byte("#!/bin/sh\necho x >> "+dir+"/times\ntest -n \"$KUBERNETES_EXEC_INFO\" && echo '{\"status\":{\"token\":\"'$1$WHO'\"}}'\n"), 0o700))
	for name, c := range map[string]struct{ user, token string }{
		"a token":   {`{token: one}`, "Bearer one"},
		"a program": {`{exec: {apiVersion: client.authentication.k8s.io/v1, command: ` + plugin + `, args: [two], env: [{name: WHO, value: "-three"}]}}`, "Bearer two-three"},
	} {
		k, err := FromFile(config(t, cluster, c.user), "")
		require.NoError(t, err, name)
		for range 2 {
			require.NoError(t, k.Read(t.Context(), "/version", nil), name)
			require.Equal(t, heard{token: c.token}, *h, name)
		}
	}
	times, err := os.ReadFile(filepath.Join(dir, "times"))
	require.NoError(t, err)
	require.Equal(t, "x\n", string(times), "the program is asked once")

	// A call with the token of somebody else must not carry the certificate of the administrator: the cluster would believe that one.
	pair := s.TLS.Certificates[0]
	raw, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	require.NoError(t, err)
	key := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}))
	k, err := FromFile(config(t, cluster, `{client-certificate-data: `+authority+`, client-key-data: `+key+`}`), "")
	require.NoError(t, err)
	k.As = "somebody"
	require.NoError(t, k.Read(t.Context(), "/version", nil))
	require.Equal(t, heard{as: "somebody", cert: true}, *h)
	other := *k
	other.HTTP, other.As, other.Token = k.Bare, "", func() (string, error) { return "theirs", nil }
	require.NoError(t, other.Read(t.Context(), "/version", nil))
	require.Equal(t, heard{token: "Bearer theirs"}, *h)
}

func TestFromFile_Refused(t *testing.T) {
	s, authority, _ := secured(t)
	good := `{server: "` + s.URL + `", certificate-authority-data: ` + authority + `}`
	for name, c := range map[string]struct{ cluster, user, context, says string }{
		"without TLS":          {`{server: "http://example.com"}`, `{token: secret}`, "", "https://"},
		"without a check":      {`{server: "https://example.com", insecure-skip-tls-verify: true}`, `{token: secret}`, "", "does not check"},
		"a password":           {good, `{username: a, password: secret}`, "", "no longer knows"},
		"another context":      {good, `{token: secret}`, "there", `no whole context "there"`},
		"a context without":    {good, `{token: secret}`, "half", "no whole context"},
		"a wrong authority":    {`{server: "https://example.com", certificate-authority-data: c2VjcmV0}`, `{token: secret}`, "", "is none"},
		"a key without a cert": {good, `{client-certificate-data: c2VjcmV0, client-key-data: c2VjcmV0}`, "", "do not fit"},
	} {
		_, err := FromFile(config(t, c.cluster, c.user), c.context)
		require.ErrorContains(t, err, c.says, name)
		require.NotContains(t, strings.ToLower(err.Error()), "secret", name)
	}
	k, err := FromFile(config(t, good, `{exec: {command: /bin/false}}`), "")
	require.NoError(t, err)
	require.ErrorIs(t, k.Read(t.Context(), "/version", nil), ErrRefused)
	// Without the authority the server is not believed.
	k, err = FromFile(config(t, `{server: "`+s.URL+`"}`, `{token: a}`), "")
	require.NoError(t, err)
	require.ErrorIs(t, k.Read(t.Context(), "/version", nil), ErrDoubt)
}
