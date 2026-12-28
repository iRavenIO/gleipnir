//go:build integration && fakeplace

package app

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/members"
)

// A stand-in for a controller joins, is confirmed by the command of an administrator, and is replaced by another, with the
// real programs and the real database.
func TestMembers_JoinConfirmReplace(t *testing.T) {
	s := prepare(t)
	s.migrate()
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	trust := members.Trust{Installation: s.issuer.Tenant, ListKey: strings.Repeat("l", 43), Administrators: []string{base64.StdEncoding.EncodeToString(public)}}
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		at := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(at, b, 0o600))
		return at
	}
	text, err := json.Marshal(trust)
	require.NoError(t, err)
	trustFile := write("trust", text)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyFile := write("key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	tokenFile := write("token", []byte(s.issuer.Token(t, map[string]any{"role": "admin"})))
	s.env = append(s.env, "GLEIPNIR_TRUST_FILE="+trustFile)
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	follow.drain()
	s.url = "http://" + api.public

	command := func(args ...string) string {
		t.Helper()
		c := exec.Command(s.program, append([]string{"members"}, args...)...)
		c.Env = []string{"GLEIPNIR_URL=" + s.url, "GLEIPNIR_TOKEN_FILE=" + tokenFile, "GLEIPNIR_TRUST_FILE=" + trustFile, "GLEIPNIR_KEY_FILE=" + keyFile}
		out, err := c.CombinedOutput()
		require.NoError(t, err, string(out))
		return string(out)
	}
	join := func() (id, memberKey, fingerprint string) {
		t.Helper()
		word, _, _ := strings.Cut(command("word"), "\n")
		public, key, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		pin := []string{strings.Repeat("c", 44)}
		body, err := json.Marshal(map[string]any{"protocol": 1, "word": word, "public_key": base64.StdEncoding.EncodeToString(public),
			"core_keys": pin, "version": "0.1.0",
			"signature": members.SignJoin(key, word, "", "0.1.0", pin)})
		require.NoError(t, err)
		status, out := s.call("", "POST", "/gleipnir/member/v1/join", "", string(body))
		require.Equal(t, 201, status, out)
		return out["id"].(string), out["key"].(string), out["fingerprint"].(string)
	}
	call := func(memberKey string) (int, members.List) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "POST", s.url+"/gleipnir/member/v1/call", strings.NewReader(`{"protocol":1,"members":0}`))
		require.NoError(t, err)
		r.Header.Set("Gleipnir-Member-Key", memberKey)
		res, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != 200 {
			return res.StatusCode, members.List{}
		}
		var out struct{ Changes []members.Signed }
		require.NoError(t, json.NewDecoder(res.Body).Decode(&out))
		list, err := trust.Replay(out.Changes)
		require.NoError(t, err)
		return res.StatusCode, list
	}

	one, oneKey, fingerprint := join()
	status, _ := call(oneKey)
	require.Equal(t, 403, status)
	command("confirm", one, "--fingerprint", fingerprint)
	status, list := call(oneKey)
	require.Equal(t, 200, status)
	require.EqualValues(t, 1, list.Round)

	two, twoKey, fingerprint := join()
	command("confirm", two, "--fingerprint", fingerprint, "--replaces", one)
	status, _ = call(oneKey)
	require.Equal(t, 403, status)
	status, list = call(twoKey)
	require.Equal(t, 200, status)
	require.EqualValues(t, 2, list.Round)
	require.Equal(t, two, list.Voter)
}
