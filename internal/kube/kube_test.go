package kube_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestClient(t *testing.T) {
	began := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	server := kubetest.New(t, testkit.Clock(began))
	c, ctx := server.Pod(), t.Context()
	made, err := c.Create(ctx, kube.Object{Name: "a", Kind: "head", Data: []byte{0, 1, 255}})
	require.NoError(t, err)
	require.Equal(t, began, made.Made)
	_, err = c.Create(ctx, made)
	require.ErrorIs(t, err, kube.ErrExists)
	got, err := c.Get(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, made, got)

	changed := made
	changed.Data = []byte("new")
	changed, err = c.Update(ctx, changed)
	require.NoError(t, err)
	_, err = c.Update(ctx, made)
	require.ErrorIs(t, err, kube.ErrChanged)
	require.ErrorIs(t, c.Remove(ctx, "a", made.Version), kube.ErrChanged)
	made.Version = ""
	_, err = c.Update(ctx, made)
	require.ErrorIs(t, err, kube.ErrRefused, "it would write over any version")
	require.NoError(t, c.Remove(ctx, "a", changed.Version))
	require.NoError(t, c.Delete(ctx, "a"))
	_, err = c.Get(ctx, "a")
	require.ErrorIs(t, err, kube.ErrNotFound)
	_, err = c.Update(ctx, changed)
	require.ErrorIs(t, err, kube.ErrNotFound)

	for _, n := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		_, err := c.Create(ctx, kube.Object{Name: n, Kind: "part", Data: []byte("x"), Fixed: true})
		require.NoError(t, err)
	}
	all, err := c.List(ctx, "part")
	require.NoError(t, err)
	require.Len(t, all, 7)
	require.Empty(t, all[0].Data)
	none, err := c.List(ctx, "head")
	require.NoError(t, err)
	require.Empty(t, none)
	fixed, err := c.Get(ctx, "b")
	require.NoError(t, err)
	_, err = c.Update(ctx, fixed)
	require.ErrorIs(t, err, kube.ErrRefused)
}

// What the API server did not do for sure is a doubt, and is tried again. What it refused is not.
func TestClient_Status(t *testing.T) {
	status := 0
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"kind":"Status"}`)
	}))
	c := &kube.Client{Server: web.URL, Namespace: "test", HTTP: web.Client(), Token: func() (string, error) { return "t", nil }}
	for s, want := range map[int]error{400: kube.ErrRefused, 401: kube.ErrRefused, 403: kube.ErrRefused, 404: kube.ErrNotFound, 408: kube.ErrDoubt,
		409: kube.ErrChanged, 410: kube.ErrRefused, 422: kube.ErrRefused, 429: kube.ErrDoubt, 500: kube.ErrDoubt, 503: kube.ErrDoubt, 504: kube.ErrDoubt} {
		status = s
		_, err := c.Create(t.Context(), kube.Object{Name: "a"})
		require.ErrorIs(t, err, want, s)
	}
	web.Close()
	_, err := c.Get(t.Context(), "a")
	require.ErrorIs(t, err, kube.ErrDoubt)
	c.Token = func() (string, error) { return "", io.EOF }
	_, err = c.Get(t.Context(), "a")
	require.ErrorIs(t, err, kube.ErrRefused)
}
