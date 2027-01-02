package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func init() { authz.RegisterRole("admin", api.MayManage) }

type bench struct {
	t     *testing.T
	env   map[string]string
	store *store.Store
	trust members.Trust
	api   *api.Handlers
	// web is the way to the installation, if it is not the usual one.
	web http.RoundTripper
	// private and member are the two keys of the cluster that joined last.
	private ed25519.PrivateKey
	member  string
}

func (b *bench) run(typed string, args ...string) (string, error) {
	b.t.Helper()
	var out bytes.Buffer
	a := &administrator{env: func(name string) string { return b.env[name] }, in: strings.NewReader(typed), out: &out, web: &http.Client{Transport: b.web}}
	err := a.run(b.t.Context(), args)
	return out.String(), err
}

func (b *bench) good(args ...string) string {
	b.t.Helper()
	out, err := b.run("", args...)
	require.NoError(b.t, err)
	return out
}

// restart makes the API forget the list that it had.
func (b *bench) restart() { b.api.Members = &members.Directory{Trust: b.trust, From: b.store} }

func open(t *testing.T) *bench {
	t.Helper()
	dir := t.TempDir()
	b := &bench{t: t, env: map[string]string{"GLEIPNIR_KEY_FILE": filepath.Join(dir, "key"), "GLEIPNIR_TRUST_FILE": filepath.Join(dir, "trust"),
		"GLEIPNIR_TOKEN_FILE": filepath.Join(dir, "token")}}
	out := b.good("key", b.env["GLEIPNIR_KEY_FILE"])
	public := regexp.MustCompile(`[A-Za-z0-9+/]{43}=`).FindString(out)
	b.trust = members.Trust{Installation: "tnt_a", ListKey: strings.Repeat("l", 43), Administrators: []string{public}}
	text, err := json.Marshal(b.trust)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(b.env["GLEIPNIR_TRUST_FILE"], text, 0o600))

	db, _ := rqtest.Open(t)
	clk := testkit.Clock(time.Now())
	c := testkit.Cache(clk)
	issuer := testkit.NewIssuer(t, c, clk)
	b.store = &store.Store{DB: db, Tenant: issuer.Tenant, Clock: clk}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "gleipnir", Cache: c, Clock: clk}, BaseURL: issuer.Base,
		InstallState: func(context.Context) (string, error) { return install.Installed, nil }, Verifier: issuer.Verifier()})
	b.api = &api.Handlers{Store: b.store}
	b.restart()
	b.api.Routes(rt)
	web := httptest.NewServer(rt.Public())
	t.Cleanup(web.Close)
	b.env["GLEIPNIR_URL"] = web.URL
	require.NoError(t, os.WriteFile(b.env["GLEIPNIR_TOKEN_FILE"], []byte(issuer.Token(t, map[string]any{"role": "admin"})+"\n"), 0o600))
	return b
}

const address = "a.example.com:8443"

// join is what a controller does: it uses a word, and prints the fingerprint that it computed itself.
func (b *bench) join() (id, fingerprint string) {
	b.t.Helper()
	word, _, _ := strings.Cut(b.good("word"), "\n")
	trust, err := members.ReadWord(word)
	require.NoError(b.t, err)
	raw, key, err := ed25519.GenerateKey(nil)
	require.NoError(b.t, err)
	public := base64.StdEncoding.EncodeToString(raw)
	pin := []string{strings.Repeat("c", 44)}
	body, err := json.Marshal(map[string]any{"protocol": 1, "word": word, "public_key": public, "core_keys": pin, "version": "0.1.0",
		"address": address, "signature": members.SignJoin(key, word, address, "0.1.0", pin)})
	require.NoError(b.t, err)
	res, err := http.Post(b.env["GLEIPNIR_URL"]+"/gleipnir/member/v1/join", "application/json", bytes.NewReader(body))
	require.NoError(b.t, err)
	defer func() { _ = res.Body.Close() }()
	var out struct{ ID, Key, Fingerprint string }
	require.NoError(b.t, json.NewDecoder(res.Body).Decode(&out))
	require.Equal(b.t, trust.Fingerprint(public, pin), out.Fingerprint)
	b.private, b.member = key, out.Key
	return out.ID, out.Fingerprint
}

func TestMembers_FromTheKeyToASecondCluster(t *testing.T) {
	b := open(t)
	info, err := os.Stat(b.env["GLEIPNIR_KEY_FILE"])
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	_, err = b.run("", "key", b.env["GLEIPNIR_KEY_FILE"])
	require.Error(t, err, "a key is never written over")

	one, fingerprint := b.join()
	require.Contains(t, b.good("list"), one+"  pending")
	_, err = b.run("", "confirm", one)
	require.ErrorContains(t, err, "Nothing was signed")
	_, err = b.run("", "confirm", one, "--fingerprint", strings.Replace(fingerprint, "-", "", 1))
	require.ErrorContains(t, err, "Nothing was signed")
	require.Contains(t, b.good("confirm", one, "--fingerprint", fingerprint, "--address", address, "--tag", "trust=own-hardware"), "Version 1 of the members, round 1.")
	require.Contains(t, b.good("list"), one+"  active, has the vote")

	two, fingerprint := b.join()
	_, err = b.run("", "confirm", two, "--fingerprint", fingerprint, "--address", address)
	require.ErrorIs(t, err, members.ErrSecond)
	_, err = b.run("yes\n", "confirm", two, "--fingerprint", fingerprint, "--address", address, "--replaces", one, "--old-is-destroyed")
	require.ErrorContains(t, err, "nothing was signed")
	out, err := b.run(destroyed+"\n", "confirm", two, "--fingerprint", fingerprint, "--address", address, "--replaces", one, "--old-is-destroyed")
	require.NoError(t, err)
	require.Contains(t, out, "round 2.")

	require.Contains(t, b.good("drain", two), "round 2.")
	require.Contains(t, b.good("resume", two), "round 2.")
	require.Contains(t, b.good("round"), "round 3.")
	require.Contains(t, b.good("gone", two), "round 3.")
	_, err = b.run("", "round")
	require.ErrorContains(t, err, "no member has the vote")
	three, waiting := b.join()
	_, err = b.run("yes\n", "gone", three)
	require.ErrorContains(t, err, "nothing was signed")
	out, err = b.run(three+"\n", "gone", three)
	require.NoError(t, err)
	require.Contains(t, out, waiting)
	require.Contains(t, out, "Done")
	list := b.good("list")
	for _, id := range []string{one, two, three} {
		require.Contains(t, list, id+"  gone")
	}

	// From here on another key signs, and this one does not.
	old := b.env["GLEIPNIR_KEY_FILE"]
	b.env["GLEIPNIR_KEY_FILE"] = old + "2"
	public := regexp.MustCompile(`[A-Za-z0-9+/]{43}=`).FindString(b.good("key", old+"2"))
	_, err = b.run("", "administrators", public)
	require.ErrorIs(t, err, members.ErrSignature)
	b.env["GLEIPNIR_KEY_FILE"] = old
	require.Regexp(t, `"checkpoint":\{"version":8,"digest":"[0-9a-f]{64}"\}`, b.good("administrators", public))
	four, fingerprint := b.join()
	_, err = b.run("", "confirm", four, "--fingerprint", fingerprint, "--address", address)
	require.ErrorIs(t, err, members.ErrSignature)
	b.env["GLEIPNIR_KEY_FILE"] = old + "2"
	require.Contains(t, b.good("confirm", four, "--fingerprint", fingerprint, "--address", address), "round 4.")
}

// The installation lies: it shows another key for the member, or changes that nobody signed.
// A run with a machine of its own may run in an ordinary pod only after an administrator typed that.
func TestMembers_Levels(t *testing.T) {
	b := open(t)
	one, fingerprint := b.join()
	_, err := b.run("", "levels", one, "--serve-below", "normal")
	require.ErrorContains(t, err, "no confirmed member")
	b.good("confirm", one, "--fingerprint", fingerprint, "--address", address)
	require.Contains(t, b.good("list"), one+"  active, has the vote, offers normal,")

	_, err = b.run("yes\n", "levels", one, "--serve-below", "normal")
	require.ErrorContains(t, err, "nothing was signed")
	_, err = b.run(shared+"\n", "levels", one, "--serve-below", "normal")
	require.NoError(t, err)
	require.Contains(t, b.good("list"), "offers normal, serves isolated runs at normal,")
	b.good("drain", one)
	b.good("resume", one)
	require.Contains(t, b.good("list"), "serves isolated runs at normal,", "another change keeps it")
	require.Contains(t, b.good("levels", one, "--level", "normal", "--level", "isolated"), "Done")
	list := b.good("list")
	require.Contains(t, list, "offers normal and isolated,")
	require.NotContains(t, list, "serves")
	for _, args := range [][]string{{"--level", "none"}, {"--level", "normal", "--level", "normal"}} {
		_, err = b.run("", append([]string{"levels", one}, args...)...)
		require.ErrorIs(t, err, members.Rule("levels"), args)
	}
	for _, args := range [][]string{{"--serve-below", "isolated"}, {"--level", "isolated", "--serve-below", "normal"}} {
		_, err = b.run(shared+"\n", append([]string{"levels", one}, args...)...)
		require.ErrorIs(t, err, members.Rule("serve_below"), args)
	}
}

func TestMembers_BelievesTheInstallationNothing(t *testing.T) {
	b := open(t)
	one, fingerprint := b.join()
	write := func(text string, args ...any) {
		t.Helper()
		_, err := b.store.DB.Exec(t.Context(), rq.Stmt{SQL: text, Args: args})
		require.NoError(t, err)
	}
	write("UPDATE gleipnir_members SET public_key = ? WHERE id = ?", b.trust.Administrators[0], one)
	_, err := b.run("", "confirm", one, "--fingerprint", fingerprint)
	require.ErrorContains(t, err, "Nothing was signed")
	write("UPDATE gleipnir_members SET state = 'active' WHERE id = ?", one)
	require.Contains(t, b.good("list"), one+"  not signed, though the installation says active")
}

// The installation shows another address, or fewer changes than before.
func TestMembers_SignsNoAddressUnseenAndNoOldList(t *testing.T) {
	b := open(t)
	one, fingerprint := b.join()
	write := func(text string) {
		t.Helper()
		_, err := b.store.DB.Exec(t.Context(), rq.Stmt{SQL: text})
		require.NoError(t, err)
	}
	write("UPDATE gleipnir_members SET address = 'evil.example.com:1'")
	_, err := b.run("", "confirm", one, "--fingerprint", fingerprint)
	require.ErrorContains(t, err, "evil.example.com:1")
	_, err = b.run("", "confirm", one, "--fingerprint", fingerprint, "--address", address)
	require.ErrorContains(t, err, "Nothing was signed")
	write("UPDATE gleipnir_members SET address = '" + address + "'")
	b.good("confirm", one, "--fingerprint", fingerprint, "--address", address)
	b.good("round")
	b.good("list")
	write("DELETE FROM gleipnir_member_changes WHERE version = 2")
	// An API that ran on refuses the shorter list itself.
	_, err = b.run("", "list")
	require.ErrorContains(t, err, "500")
	b.restart()
	for _, args := range [][]string{{"list"}, {"round"}, {"gone", one}} {
		_, err = b.run("", args...)
		require.ErrorContains(t, err, "fewer or other changes")
		require.ErrorContains(t, err, `shown now: "checkpoint":{"version":1,`)
	}
	// After an honest restore the file is put aside, and the command goes on from what is there.
	seen := b.env["GLEIPNIR_KEY_FILE"] + ".seen"
	require.NoError(t, os.Rename(seen, seen+".old"))
	require.Contains(t, b.good("round"), "Version 2 of the members")
}

// lost brings a change to the installation, and loses the answer.
type lost struct{}

func (lost) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && r.Method == "PATCH" {
		_ = res.Body.Close()
		return nil, errors.New("lost")
	}
	return res, err
}

func TestMembers_ALostAnswerLosesNoCheckpoint(t *testing.T) {
	b := open(t)
	public := regexp.MustCompile(`[A-Za-z0-9+/]{43}=`).FindString(b.good("key", b.env["GLEIPNIR_KEY_FILE"]+"2"))
	b.web = lost{}
	_, err := b.run("", "administrators", public)
	require.ErrorContains(t, err, "may count already or later")
	b.web = nil
	changes, _, err := b.store.Changes(t.Context(), 0)
	require.NoError(t, err)
	list, err := b.trust.Replay(changes)
	require.NoError(t, err)
	require.EqualValues(t, 1, list.Version)
	require.Contains(t, b.good("list"), `"checkpoint":{"version":1,"digest":"`+list.Digest+`"}`)
}

func TestMembers_AFailedWriteKeepsWhatWasSeen(t *testing.T) {
	b := open(t)
	b.good("administrators", b.trust.Administrators[0])
	file := b.env["GLEIPNIR_KEY_FILE"] + ".seen"
	before, err := os.ReadFile(file)
	require.NoError(t, err)
	// Nothing can be written through this link, though it could be renamed.
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "none", "none"), file+".new"))
	_, err = b.run("", "list")
	require.ErrorContains(t, err, "cannot be kept")
	after, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestMembers_Usage(t *testing.T) {
	b := open(t)
	for _, args := range [][]string{nil, {"none"}, {"confirm"}, {"confirm", "a", "b"}, {"list", "a"}, {"rekey"}, {"patience"}, {"patience", "x"}, {"patience", "1h0.5s"}, {"looked", "a"}, {"list-key", "a", "b"}, {"administrators"}, {"drain", "a", "--no-vote"}, {"levels"}, {"levels", "a", "--tag", "b=c"},
		{"round", "--none"}, {"gone", "a", "--old-is-destroyed", "b"}} {
		_, err := b.run("", args...)
		require.ErrorIs(t, err, errUsage, "%v", args)
	}
	require.NoError(t, os.Chmod(b.env["GLEIPNIR_KEY_FILE"], 0o644))
	one, fingerprint := b.join()
	_, err := b.run("", "confirm", one, "--fingerprint", fingerprint, "--address", address)
	require.ErrorContains(t, err, "chmod 600")
	for _, address := range []string{"", "http://example.com", "ftp://localhost", "example.com"} {
		b.env["GLEIPNIR_URL"] = address
		_, err := b.run("", "word")
		require.ErrorContains(t, err, "GLEIPNIR_URL", address)
	}
}

func TestMembers_ANewKeyOfACluster(t *testing.T) {
	b := open(t)
	id, fingerprint := b.join()
	b.good("confirm", id, "--fingerprint", fingerprint, "--address", address)
	_, err := b.run("", "rekey", id, "--fingerprint", fingerprint)
	require.ErrorContains(t, err, "asks for no new key")

	raw, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	fresh := base64.StdEncoding.EncodeToString(raw)
	body, err := json.Marshal(map[string]any{"public_key": fresh, "signature": members.SignKey(b.private, "tnt_a", id, fresh)})
	require.NoError(t, err)
	r, err := http.NewRequestWithContext(t.Context(), "POST", b.env["GLEIPNIR_URL"]+"/gleipnir/member/v1/key", bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Gleipnir-Member-Key", b.member)
	res, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	var out struct{ Fingerprint string }
	require.NoError(t, json.NewDecoder(res.Body).Decode(&out))

	require.Contains(t, b.good("list"), "asks for a new key")
	_, err = b.run("", "rekey", id, "--fingerprint", fingerprint)
	require.ErrorContains(t, err, "Nothing was signed", "the fingerprint of the old key")
	b.good("rekey", id, "--fingerprint", out.Fingerprint)
	list, err := b.api.Members.List(t.Context())
	require.NoError(t, err)
	require.Equal(t, fresh, list.Members[id].PublicKey)
	require.NotContains(t, b.good("list"), "asks for a new key")
}

func TestMembers_PatienceKeyAndLook(t *testing.T) {
	b := open(t)
	b.good("patience", "90m")
	_, err := b.run("", "patience", "5m")
	require.ErrorIs(t, err, members.Rule("patience"))
	_, err = b.run("", "list-key")
	require.ErrorContains(t, err, "no key for the list yet")
	fresh := strings.Repeat("m", 43)
	b.good("list-key", fresh)
	_, err = b.run("no\n", "looked")
	require.Error(t, err)
	_, err = b.run(looked+"\n", "looked")
	require.NoError(t, err)
	list, err := b.api.Members.List(t.Context())
	require.NoError(t, err)
	require.Equal(t, []any{int64(5400), fresh, int64(3), int64(3)}, []any{list.Patience, list.ListKey, list.Looked, list.Version})
}
