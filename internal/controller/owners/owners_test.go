package owners

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/odin/pkg/testkit"
)

const (
	a = "gl-aaaaaaaaaaaaaaaaaaaa"
	b = "gl-bbbbbbbbbbbbbbbbbbbb"
)

var secrets = kube.Kind{Version: "v1", Plural: "secrets"}

func secret(name string) map[string]any { return object("v1", "Secret", kube.Meta{Name: name}, nil) }

func TestMake_AllThatAnOwnerNeeds(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	require.NoError(t, o.Make(t.Context(), a))
	rbac := "/apis/rbac.authorization.k8s.io/v1/namespaces/"
	require.Equal(t, []string{
		"/api/v1/namespaces/" + a,
		"/api/v1/namespaces/" + a + "/resourcequotas/owner",
		"/api/v1/namespaces/" + a + "/serviceaccounts/owner",
		"/apis/gleipnir.iraven.io/v1alpha1/owners/" + a,
		rbac + "aviary-system/rolebindings/" + a,
		rbac + a + "/rolebindings/gleipnir-owner",
		rbac + a + "/rolebindings/gleipnir-owner-keys",
		rbac + a + "/rolebindings/gleipnir-owner-token",
	}, s.Names())
	for path, want := range map[string][3]string{
		rbac + "aviary-system/rolebindings/" + a:        {"aviary-client", a, "owner"},
		rbac + a + "/rolebindings/gleipnir-owner":       {"gleipnir-owner", a, "owner"},
		rbac + a + "/rolebindings/gleipnir-owner-keys":  {"gleipnir-owner-keys", "aviary-system", "aviary-operator"},
		rbac + a + "/rolebindings/gleipnir-owner-token": {"gleipnir-owner-token", "test", "controller"},
	} {
		is := s.Read(path)
		to := is["subjects"].([]any)
		require.Len(t, to, 1, path)
		who := to[0].(map[string]any)
		require.Equal(t, want, [3]string{is["roleRef"].(map[string]any)["name"].(string), who["namespace"].(string), who["name"].(string)}, path)
	}
	require.Equal(t, map[string]any{"count/secrets": "100", "count/runs.aviary.iraven.io": "5000"},
		s.Read("/api/v1/namespaces/" + a + "/resourcequotas/owner")["spec"].(map[string]any)["hard"])
	require.Equal(t, Ready, s.Read("/apis/gleipnir.iraven.io/v1alpha1/owners/" + a)["status"].(map[string]any)["state"])
}

func TestMake_GoesOnAfterEachCut(t *testing.T) {
	now := testkit.Clock(time.Now())
	whole := kubetest.New(t, now)
	require.NoError(t, (&Owners{Kube: whole.Pod().Client, Self: "controller", Clock: now}).Make(t.Context(), a))
	for n := range 9 {
		for _, lost := range []bool{false, true} {
			s := kubetest.New(t, now)
			require.Error(t, (&Owners{Kube: s.Pod().Dies(n, lost).Client, Self: "controller", Clock: now}).Make(t.Context(), a), "%d %v", n, lost)
			next := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
			require.NoError(t, next.Make(t.Context(), a), "%d %v", n, lost)
			require.Equal(t, whole.Names(), s.Names(), "%d %v", n, lost)
			require.NoError(t, next.As(a).CreateKind(t.Context(), secrets, a, secret("x"), nil))
		}
	}
}

func TestMake_ManyAtOnceMakeOne(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	var all sync.WaitGroup
	got := make(chan error, 20)
	for range 4 {
		// Each copy has a memory of its own.
		o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
		for range 5 {
			all.Go(func() { got <- o.Make(t.Context(), a) })
		}
	}
	all.Wait()
	close(got)
	for err := range got {
		require.NoError(t, err)
	}
	require.Len(t, s.Names(), 8)
}

func TestMake_RefusesWhatIsNotItsOwn(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	for _, name := range []string{"", "default", "aviary-system", "gl-", "gl-AAAAAAAAAAAAAAAAAAAA", a + "a", "gl-aaaaaaaaaaaaaaaaaaa1", a + "/x"} {
		require.Error(t, o.Make(t.Context(), name), name)
		_, err := o.As(name).Token()
		require.Error(t, err, name)
	}
	require.Empty(t, s.Names())
	s.Set("/api/v1/namespaces/"+a, map[string]any{"metadata": map[string]any{"name": a}})
	require.ErrorIs(t, o.Make(t.Context(), a), ErrForeign)
	require.Nil(t, s.Read("/apis/rbac.authorization.k8s.io/v1/namespaces/"+a+"/rolebindings/gleipnir-owner"))
}

func TestAs_OneOwnerReachesNoOther(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	require.NoError(t, o.Make(t.Context(), a))
	require.NoError(t, o.Make(t.Context(), b))
	one, two := o.As(a), o.As(b)
	require.NoError(t, two.CreateKind(t.Context(), secrets, b, secret("key"), nil))
	require.NoError(t, two.GetKind(t.Context(), secrets, b, "key", nil))
	require.ErrorIs(t, one.GetKind(t.Context(), secrets, b, "key", nil), kube.ErrRefused)
	require.ErrorIs(t, one.CreateKind(t.Context(), secrets, b, secret("other"), nil), kube.ErrRefused)
	require.ErrorIs(t, o.Kube.GetKind(t.Context(), secrets, b, "key", nil), kube.ErrRefused, "the controller itself reads no key")
}

func TestAs_ATokenIsFetchedAgainBeforeItsEnd(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	require.NoError(t, o.Make(t.Context(), a))
	c := o.As(a)
	require.Zero(t, s.Issued(), "no token without a call")
	require.NoError(t, c.CreateKind(t.Context(), secrets, a, secret("key"), nil))
	// Two hours of calls, one each minute: none of them meets a dead token, and a token serves several of them.
	for range 120 {
		now.Add(time.Minute)
		require.NoError(t, c.GetKind(t.Context(), secrets, a, "key", nil))
	}
	require.Equal(t, 16, s.Issued())
}

func TestAs_WhatWasTakenAwayIsMadeAgain(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	require.NoError(t, o.Make(t.Context(), a))
	s.Set("/apis/rbac.authorization.k8s.io/v1/namespaces/"+a+"/rolebindings/gleipnir-owner-token", nil)
	require.NoError(t, o.Make(t.Context(), a))
	_, err := o.As(a).Token()
	require.ErrorIs(t, err, kube.ErrRefused)
	require.NoError(t, o.Make(t.Context(), a))
	_, err = o.As(a).Token()
	require.NoError(t, err)
}

// An administrator speaks for the controller. A call as an owner has the token of that owner, and neither the word nor the certificate of the
// administrator, which the cluster would believe instead.
func TestAs_LeavesTheAdministratorBehind(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	k := *s.Pod().Client
	k.As, k.Bare = "controller", &http.Client{}
	o := &Owners{Kube: &k, Self: "controller", Clock: now}
	as := o.As(a)
	require.Empty(t, as.As)
	require.Same(t, k.Bare, as.HTTP)
	require.NotSame(t, k.Bare, k.HTTP)
}

func TestRemove(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	o := &Owners{Kube: s.Pod().Client, Self: "controller", Clock: now}
	require.NoError(t, o.Make(t.Context(), a))
	require.NoError(t, o.Make(t.Context(), b))
	require.NoError(t, o.Remove(t.Context(), a))
	s.Empty(a) // what the cluster does with a namespace that goes
	require.NoError(t, o.Remove(t.Context(), a), "again")
	for _, name := range s.Names() {
		require.NotContains(t, name, a)
	}
	gone, err := o.Gone(t.Context(), a)
	require.NoError(t, err)
	require.True(t, gone)
	gone, err = o.Gone(t.Context(), b)
	require.NoError(t, err)
	require.False(t, gone)

	s.Set("/api/v1/namespaces/"+a, map[string]any{"metadata": map[string]any{"name": a}})
	require.ErrorIs(t, o.Remove(t.Context(), a), ErrForeign)
	require.NotNil(t, s.Read("/api/v1/namespaces/"+a))
	require.Error(t, o.Remove(t.Context(), "kube-system"))
}
