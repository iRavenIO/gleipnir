package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/core/runkey"
	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/clock"
)

// identityOf makes what a core shows of itself.
func identityOf(t *testing.T) ([]byte, string) {
	t.Helper()
	one, err := mldsa.GenerateKey(mldsa.MLDSA87())
	require.NoError(t, err)
	two, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	point, err := two.PublicKey.Bytes()
	require.NoError(t, err)
	first, err := record.NewPublicKey(record.AlgMLDSA87, one.PublicKey().Bytes())
	require.NoError(t, err)
	second, err := record.NewPublicKey(record.AlgECDSAP384, point[1:])
	require.NoError(t, err)
	i := runkey.Identity{Keys: []record.PublicKey{first, second}}
	b, err := i.Bytes()
	require.NoError(t, err)
	return b, i.Fingerprint()
}

func speaks(t *testing.T, more map[string]string) (*speaker, *kubetest.Server) {
	t.Helper()
	k := kubetest.New(t, clock.System{})
	k.Set("/api/v1/namespaces/test/secrets/"+controller.SecretName, map[string]any{"metadata": map[string]any{"name": controller.SecretName}})
	k.Set("/apis/gleipnir.iraven.io/v1alpha1/namespaces/test/members/"+controller.MemberName,
		map[string]any{"metadata": map[string]any{"name": controller.MemberName}, "spec": map[string]any{}})
	identity, fingerprint := identityOf(t)
	file := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(file, identity, 0o600))
	k.Set("/apis/aviary.iraven.io/v1alpha1/clusterpolicies/aviary", map[string]any{"spec": map[string]any{}, "status": map[string]any{"coreFingerprint": fingerprint}})
	env := map[string]string{"GLEIPNIR_URL": "https://odin.example.com", "GLEIPNIR_RUNS_NAMESPACE": "runs", "GLEIPNIR_CORE_IDENTITY_FILE": file,
		"GLEIPNIR_FILES_DIR": t.TempDir()}
	for name, v := range more {
		env[name] = v
	}
	return &speaker{env: func(n string) string { return env[n] }, kube: k.Pod().Client, web: http.DefaultClient, out: io.Discard, name: "one", clock: clock.System{}}, k
}

func TestController_WhatIsSetWrong(t *testing.T) {
	for name, wrong := range map[string]map[string]string{
		"GLEIPNIR_URL":                {"GLEIPNIR_URL": "http://odin.example.com"},
		"GLEIPNIR_RUNS_NAMESPACE":     {"GLEIPNIR_RUNS_NAMESPACE": "a/b"},
		"GLEIPNIR_ROOM":               {"GLEIPNIR_ROOM": "0"},
		"GLEIPNIR_CORE_IDENTITY_FILE": {"GLEIPNIR_CORE_IDENTITY_FILE": "/is/not/there"},
		"GLEIPNIR_FILES_DIR":          {"GLEIPNIR_FILES_DIR": "/is/not/there"},
		"GLEIPNIR_JOIN_WORD_FILE":     {"GLEIPNIR_JOIN_WORD_FILE": "/is/not/there"},
	} {
		s, _ := speaks(t, wrong)
		require.ErrorContains(t, s.run(t.Context()), name)
	}
}

func TestController_AnotherCore(t *testing.T) {
	identity, _ := identityOf(t)
	file := filepath.Join(t.TempDir(), "another")
	require.NoError(t, os.WriteFile(file, identity, 0o600))
	s, _ := speaks(t, map[string]string{"GLEIPNIR_CORE_IDENTITY_FILE": file})
	require.ErrorContains(t, s.run(t.Context()), "cannot be trusted")
}

// The command joins once. It shows the fingerprint, and never the word or the key.
func TestController_Joins(t *testing.T) {
	trust := members.Trust{Installation: "tnt_a", ListKey: strings.Repeat("l", 43), Administrators: []string{base64.StdEncoding.EncodeToString(make([]byte, 32))}}
	word, _, err := trust.NewWord()
	require.NoError(t, err)
	joins, key, calls := 0, members.NewKey(), make(chan string, 100)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/join") {
			calls <- r.Header.Get("Gleipnir-Member-Key")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"code":"member_not_confirmed"}}`)
			return
		}
		joins++
		var in struct {
			PublicKey string   `json:"public_key"`
			CoreKeys  []string `json:"core_keys"`
			Word      string   `json:"word"`
			Version   string   `json:"version"`
			Signature string   `json:"signature"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if in.Word != word || !members.JoinSigned(in.PublicKey, in.Signature, word, "", in.Version, in.CoreKeys) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "mem_1", "key": key, "state": "pending", "fingerprint": trust.Fingerprint(in.PublicKey, in.CoreKeys)})
	}))
	t.Cleanup(web.Close)
	file := filepath.Join(t.TempDir(), "word")
	require.NoError(t, os.WriteFile(file, []byte(word+"\n"), 0o600))
	s, k := speaks(t, map[string]string{"GLEIPNIR_URL": web.URL, "GLEIPNIR_JOIN_WORD_FILE": file})
	for range 2 {
		var said strings.Builder
		s.out = &said
		ctx, stop := context.WithCancel(t.Context())
		over := make(chan error, 1)
		go func() { over <- s.run(ctx) }()
		select {
		case got := <-calls:
			require.Equal(t, key, got)
		case <-time.After(20 * time.Second):
			t.Fatal("the command does not call")
		}
		stop()
		require.NoError(t, <-over)
		require.Contains(t, said.String(), "mem_1")
		require.NotContains(t, said.String(), key)
		require.NotContains(t, said.String(), word)
		require.NoError(t, os.RemoveAll(file))
	}
	require.Equal(t, 1, joins)
	shown := k.Read("/apis/gleipnir.iraven.io/v1alpha1/namespaces/test/members/gleipnir")["status"].(map[string]any)
	require.NotEmpty(t, shown["fingerprint"])
}
