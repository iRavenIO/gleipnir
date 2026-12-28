//go:build integration && fakeplace

package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/ids"
)

// leaks names the secrets that stand in a log, whole or as their hash.
func leaks(log string, secrets map[string]string) (out []string) {
	for name, secret := range secrets {
		sum := sha256.Sum256([]byte(secret))
		for _, form := range []string{secret, base64.StdEncoding.EncodeToString([]byte(secret)), hex.EncodeToString(sum[:]),
			base64.StdEncoding.EncodeToString(sum[:]), base64.RawURLEncoding.EncodeToString(sum[:])} {
			if strings.Contains(log, form) {
				out = append(out, name)
				break
			}
		}
	}
	return out
}

func TestLeaks(t *testing.T) {
	secrets := map[string]string{"a": "one-secret", "b": "another"}
	require.Empty(t, leaks(`{"msg":"request","status":200}`, secrets))
	require.Equal(t, []string{"a"}, leaks(`{"msg":"x","key":"one-secret"}`, secrets))
	sum := sha256.Sum256([]byte("another"))
	require.Equal(t, []string{"b"}, leaks(`{"msg":"x","hash":"`+hex.EncodeToString(sum[:])+`"}`, secrets))
}

// Every route is called with a right and with a wrong credential, by the real programs at the level debug. No line of their logs holds one.
func TestLog_HoldsNoCredential(t *testing.T) {
	c := startClusters(t, "ODIN_LOG_LEVEL=debug")
	id, memberKey, fingerprint, word, signature := c.joined()
	c.command("confirm", id, "--fingerprint", fingerprint)
	token := c.issuer.Token(t, map[string]any{"role": "admin"})
	run := c.create(token, 60, "echo hi")
	require.Equal(t, "completed", c.ended(token, run)["state"])

	scopes := []string{api.MayCreate, api.MayRead, api.MayControl, api.MayManage}
	keyToken, err := os.ReadFile(c.stack.KeyServiceTokenFile())
	require.NoError(t, err)
	secretOfWord, _, _ := strings.Cut(word, ".")
	secrets := map[string]string{"the word": word, "the secret of the word": secretOfWord, "the key of a member": memberKey, "the signature of a join": signature,
		"the token of a caller": token, "the key of a client": c.issuer.Key(t, scopes...),
		"a wrong token": token[:len(token)-8] + "AAAAAAAA", "a wrong key of a client": c.issuer.Key(t, scopes...) + "a",
		"a wrong key of a member": memberKey[:len(memberKey)-4] + "aaaa", "a wrong word": secretOfWord[:len(secretOfWord)-4] + "aaaa" + word[len(secretOfWord):],
		"the secret of the object store": c.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"), "the token of the key service": strings.TrimSpace(string(keyToken))}
	for name, s := range secrets {
		require.Greater(t, len(s), 8, name)
	}

	call := func(pattern, header, credential, body string) int {
		t.Helper()
		method, path, _ := strings.Cut(pattern, " ")
		path = strings.NewReplacer("{id}", run, "{number}", "1.1", "{position}", "0", "{input}", "workspace", "{path...}", "patch").Replace(path)
		r, err := http.NewRequestWithContext(t.Context(), method, c.url+path, strings.NewReader(body))
		require.NoError(t, err)
		if header != "" {
			r.Header.Set(header, credential)
		}
		r.Header.Set("Idempotency-Key", ids.New("idk"))
		res, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		return res.StatusCode
	}
	// A leader takes and places a run, is refused with a term far ahead, and meets a database that was put back.
	waits := c.send(token, `{"kind":"command","image":"standard","command":["true"],"place":"`+id+`"}`)
	lead := func(path string, more map[string]any) (int, map[string]any) {
		t.Helper()
		body := map[string]any{"protocol": 1, "round": 1, "term": 1}
		maps.Copy(body, more)
		b, err := json.Marshal(body)
		require.NoError(t, err)
		r, err := http.NewRequestWithContext(t.Context(), "POST", c.url+"/gleipnir/member/v1/"+path, bytes.NewReader(b))
		require.NoError(t, err)
		r.Header.Set("Gleipnir-Member-Key", memberKey)
		res, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		var out map[string]any
		require.NoError(t, json.NewDecoder(res.Body).Decode(&out))
		return res.StatusCode, out
	}
	good := func(path string, more map[string]any) map[string]any {
		t.Helper()
		status, out := lead(path, more)
		require.Equal(t, 200, status, "%s: %v", path, out)
		return out
	}
	refused := func(code, path string, more map[string]any) map[string]any {
		t.Helper()
		_, out := lead(path, more)
		e, ok := out["error"].(map[string]any)
		require.True(t, ok, "%s: %v", path, out)
		require.Equal(t, code, e["code"])
		return e
	}
	seen := good("take", map[string]any{"want": 1})["seen"]
	good("placed", map[string]any{"seen": seen, "run": waits, "member": id, "number": "1.1", "state": "placed"})
	refused("term_too_far", "take", map[string]any{"seen": seen, "want": 1, "term": 900})
	restore := refused("restored", "take", map[string]any{"seen": "lif_00000000000000000000000000.7", "want": 1})["details"].(map[string]any)["restore"]
	seen = good("restored", map[string]any{"restore": restore, "log_whole_since": "2026-01-01T00:00:00Z", "ended": []string{waits}})["seen"]
	good("went_back", map[string]any{"seen": seen})

	rt := authz.NewRouter(authz.Deps{})
	(&api.Handlers{}).Routes(rt)
	require.NotEmpty(t, rt.Routes())
	for _, route := range rt.Routes() {
		p := route.Pattern
		_, path, _ := strings.Cut(p, " ")
		switch {
		case !route.Rule.AllowAnonymous:
			for _, right := range []string{"the token of a caller", "the key of a client"} {
				require.NotEqual(t, 401, call(p, "Authorization", "Bearer "+secrets[right], "{}"), "%s with %s", p, right)
			}
			for _, wrong := range []string{"a wrong token", "a wrong key of a client", "the key of a member"} {
				require.Equal(t, 401, call(p, "Authorization", "Bearer "+secrets[wrong], "{}"), "%s with %s", p, wrong)
			}
		case path == "/gleipnir/member/v1/join":
			for _, w := range []string{word, secrets["a wrong word"]} {
				body := `{"protocol":1,"word":"` + w + `","public_key":"` + base64.StdEncoding.EncodeToString(make([]byte, 32)) + `","core_keys":["` +
					strings.Repeat("c", 44) + `"],"version":"0.1.0","signature":"` + signature + `"}`
				require.GreaterOrEqual(t, call(p, "", "", body), 400)
			}
		case strings.HasPrefix(path, "/gleipnir/member/v1/"):
			wrong := call(p, "Gleipnir-Member-Key", secrets["a wrong key of a member"], "{}")
			require.Contains(t, []int{401, 403}, wrong, p)
			require.NotEqual(t, wrong, call(p, "Gleipnir-Member-Key", memberKey, `{"protocol":1}`), p)
		default:
			t.Errorf("%s: this test does not know which credential the route takes", p)
		}
	}

	c.api.stop(t)
	c.follow.stop(t)
	for name, v := range map[string]*service{"api": c.api, "follow": c.follow} {
		log := v.log.String() + v.faults.String()
		require.Contains(t, log, `"service.ready"`, name)
		require.Empty(t, leaks(log, secrets), name)
	}
	for _, line := range []string{"/gleipnir/member/v1/take", "term_too_far", "log_went_back"} {
		require.Contains(t, c.api.log.String(), line)
	}

	// One line with a secret that was made for it goes into the log of the real program, and is found there.
	planted := map[string]string{"a planted secret": members.NewKey()}
	require.Empty(t, leaks(c.follow.log.String(), planted))
	c.env = append(c.env, "GLEIPNIR_TEST_SECRET="+planted["a planted secret"])
	follow := c.start("follow")
	follow.drain()
	follow.stop(t)
	require.Equal(t, []string{"a planted secret"}, leaks(follow.log.String()+follow.faults.String(), planted))
}
