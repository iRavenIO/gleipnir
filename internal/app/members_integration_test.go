//go:build integration && fakeplace

package app

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/signed"
)

// clusters are the programs with the keys of an administrator, and stand-ins for controllers.
type clusters struct {
	*setup
	trust   members.Trust
	command func(args ...string) string
	api     *service
	follow  *service
}

// listKey is the key that follow makes at its first start. An administrator reads it, and writes the trust file with it.
func (s *setup) listKey() string {
	t := s.t
	t.Helper()
	api, follow := s.start("api"), s.start("follow")
	s.url = "http://" + api.public
	var key string
	require.Eventually(t, func() bool {
		_, out := s.call(s.issuer.Token(t, map[string]any{"role": "admin"}), "GET", "/gleipnir/v1/members", "", "")
		key, _ = out["list_key"].(string)
		return key != ""
	}, 30*time.Second, 100*time.Millisecond)
	api.stop(t)
	follow.stop(t)
	require.Contains(t, follow.log.String(), key, "the log of follow says it too")
	return key
}

func startClusters(t *testing.T, env ...string) *clusters {
	t.Helper()
	s := prepare(t)
	s.migrate()
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	c := &clusters{setup: s, trust: members.Trust{Installation: s.issuer.Tenant, ListKey: s.listKey(),
		Administrators: []string{base64.StdEncoding.EncodeToString(public)}}}
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		at := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(at, b, 0o600))
		return at
	}
	text, err := json.Marshal(c.trust)
	require.NoError(t, err)
	trustFile := write("trust", text)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyFile := write("key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	tokenFile := write("token", []byte(s.issuer.Token(t, map[string]any{"role": "admin"})))
	s.env = append(s.env, "GLEIPNIR_TRUST_FILE="+trustFile)
	s.env = append(s.env, env...)
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	follow.drain()
	c.api, c.follow = api, follow
	s.url = "http://" + api.public
	c.command = func(args ...string) string {
		t.Helper()
		p := exec.Command(s.program, append([]string{"members"}, args...)...)
		p.Env = []string{"GLEIPNIR_URL=" + s.url, "GLEIPNIR_TOKEN_FILE=" + tokenFile, "GLEIPNIR_TRUST_FILE=" + trustFile, "GLEIPNIR_KEY_FILE=" + keyFile}
		out, err := p.CombinedOutput()
		require.NoError(t, err, string(out))
		return string(out)
	}
	return c
}

func (c *clusters) join() (id, memberKey, fingerprint string) {
	c.t.Helper()
	id, memberKey, fingerprint, _, _ = c.joined()
	return id, memberKey, fingerprint
}

// joined also gives the word and the signature with which the controller joined.
func (c *clusters) joined() (id, memberKey, fingerprint, word, signature string) {
	t := c.t
	t.Helper()
	word, _, _ = strings.Cut(c.command("word"), "\n")
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	pin := []string{strings.Repeat("c", 44)}
	signature = members.SignJoin(key, word, "", "0.1.0", pin)
	body, err := json.Marshal(map[string]any{"protocol": 1, "word": word, "public_key": base64.StdEncoding.EncodeToString(public),
		"core_keys": pin, "version": "0.1.0", "signature": signature})
	require.NoError(t, err)
	status, out := c.call("", "POST", "/gleipnir/member/v1/join", "", string(body))
	require.Equal(t, 201, status, out)
	return out["id"].(string), out["key"].(string), out["fingerprint"].(string), word, signature
}

// asMember calls as a controller, and reads a good answer into out.
func (c *clusters) asMember(memberKey, method, path string, body, out any) (int, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	r, err := http.NewRequestWithContext(c.t.Context(), method, c.url+"/gleipnir/member/v1/"+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	r.Header.Set("Gleipnir-Member-Key", memberKey)
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != 200 || out == nil {
		return res.StatusCode, nil
	}
	return res.StatusCode, json.NewDecoder(res.Body).Decode(out)
}

// A stand-in for a controller joins, is confirmed by the command of an administrator, and is replaced by another, with the
// real programs and the real database.
func TestMembers_JoinConfirmReplace(t *testing.T) {
	c := startClusters(t)
	call := func(memberKey string) (int, members.List) {
		t.Helper()
		var out struct{ Changes []members.Signed }
		status, err := c.asMember(memberKey, "POST", "call", map[string]any{"protocol": 1, "members": 0}, &out)
		require.NoError(t, err)
		if status != 200 {
			return status, members.List{}
		}
		list, err := c.trust.Replay(out.Changes)
		require.NoError(t, err)
		return status, list
	}

	one, oneKey, fingerprint := c.join()
	status, _ := call(oneKey)
	require.Equal(t, 403, status)
	c.command("confirm", one, "--fingerprint", fingerprint)
	status, list := call(oneKey)
	require.Equal(t, 200, status)
	require.EqualValues(t, 1, list.Round)

	two, twoKey, fingerprint := c.join()
	c.command("confirm", two, "--fingerprint", fingerprint, "--replaces", one)
	status, _ = call(oneKey)
	require.Equal(t, 403, status)
	status, list = call(twoKey)
	require.Equal(t, 200, status)
	require.EqualValues(t, 2, list.Round)
	require.Equal(t, two, list.Voter)
}

// The list and the token are signed by follow alone, with the key service and the accounts of the two services.
func TestMembers_SignedList(t *testing.T) {
	c := startClusters(t)
	id, key, fingerprint := c.join()
	c.command("confirm", id, "--fingerprint", fingerprint)
	held := members.Held{List: c.trust.Start()}
	newer := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			var in members.Listed
			status, err := c.asMember(key, "GET", fmt.Sprintf("list?after=%d&changes=%d", held.Sheet.Version, held.List.Version), nil, &in)
			require.NoError(t, err)
			require.Equal(t, 200, status)
			if in.Key.Kty == "" {
				return false
			}
			held, err = held.Take(t.Context(), in, time.Now())
			require.NoError(t, err)
			return held.List.Members[id].State != ""
		}, time.Minute, 100*time.Millisecond)
	}
	newer()
	var token struct {
		Token json.RawMessage `json:"token"`
		Key   signed.JWK      `json:"key"`
	}
	require.Eventually(t, func() bool {
		status, err := c.asMember(key, "GET", "token", nil, &token)
		return err == nil && status == 200
	}, time.Minute, 100*time.Millisecond)
	_, err := held.Speaks(t.Context(), token.Token, token.Key, held.List.Members[id].PublicKey, time.Now())
	require.NoError(t, err)

	// The account of the service that answers cannot open the key, so it cannot sign.
	sealed := c.read("SELECT sealed_private FROM gleipnir_signing_key WHERE state = 'live'")[0]
	place := c.read("SELECT id FROM gleipnir_signing_key WHERE state = 'live'")[0]
	name, err := instance.Parse(c.stack.Var("ODIN_NAME"))
	require.NoError(t, err)
	account, err := sealer.OpenWithTokenFile(c.stack.Var("ODIN_KEYSERVICE_URL"), c.account("DEV_GLEIPNIR_TOKEN_FILE"), name)
	require.NoError(t, err)
	_, err = account.Open(t.Context(), "odin-gleipnir-signing", sealed, "gleipnir_signing_key/"+place+"/sealed_private")
	require.ErrorIs(t, err, sealer.ErrRefused)
	_, err = account.Seal(t.Context(), "odin-gleipnir-signing", []byte("a key of its own"), place)
	require.ErrorIs(t, err, sealer.ErrRefused)

	// A new key signs nothing until an administrator has named it.
	p := exec.Command(c.program, "new-list-key")
	p.Env = append(slices.Clone(c.env), "ODIN_KEYSERVICE_TOKEN_FILE="+c.account("DEV_GLEIPNIR_FOLLOW_TOKEN_FILE"))
	var fault bytes.Buffer
	p.Stderr = &fault
	out, err := p.Output()
	require.NoError(t, err, fault.String())
	fresh := strings.TrimSpace(string(out))
	require.True(t, members.ListKeyAllowed(fresh), fresh)
	require.NotEqual(t, c.trust.ListKey, fresh)
	require.Contains(t, c.command("list-key"), fresh)
	c.command("list-key", fresh)
	version := held.Sheet.Version
	require.Eventually(t, func() bool { newer(); return held.Sheet.Version > version && held.List.ListKey == fresh }, time.Minute, 100*time.Millisecond)
}
