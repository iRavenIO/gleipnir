//go:build proof

package controller

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/ids"
)

var secrets = kube.Kind{Version: "v1", Plural: "secrets"}

func secret(name, kind string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "Secret", "type": kind, "metadata": map[string]any{"name": name}}
}

// owners is a part of TestCommand: two people each run a command, and neither account reaches what the other has.
func (i *installation) owners(t *testing.T) {
	was := i.person
	defer func() { i.person = was }()
	one, two := ids.New("usr"), ids.New("usr")
	// The run of the first lasts longer than one token of its owner.
	i.person = one
	long := i.ask(1, "sh", "-c", "echo begin; sleep 660; echo end")[0]
	i.person = two
	other := i.ask(2, "sh", "-c", "echo secret of two; sleep 120")
	i.until("all run", 6*time.Minute, func() bool { return i.states(append(other, long))[string(domain.Running)] == 3 })

	spaces := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(kubectl(t, "", "get", "runs.aviary.iraven.io", "-A", "-o",
		`jsonpath={range .items[*]}{.metadata.name} {.metadata.namespace} {.metadata.uid} {.status.id}{"\n"}{end}`)), "\n") {
		name, rest, _ := strings.Cut(line, " ")
		spaces[name] = rest
	}
	at := func(run string) (space, uid, id string) {
		f := strings.Fields(spaces[controller.NameOf(run)])
		require.Len(t, f, 3, run)
		return f[0], f[1], f[2]
	}
	a, aUID, aID := at(long)
	b, bUID, bID := at(other[0])
	again, _, _ := at(other[1])
	require.Equal(t, b, again, "one owner has one namespace")
	require.NotEqual(t, a, b)
	require.True(t, owners.Valid(a) && owners.Valid(b), "%s %s", a, b)

	w := work(t)
	as, name := w.Owners.As(a), controller.NameOf(other[0])
	require.NoError(t, as.GetKind(t.Context(), controller.Runs, a, controller.NameOf(long), nil), "its own run")
	_, err := kube.ListKind[controller.Assignment](t.Context(), as, controller.Runs, b)
	for what, err := range map[string]error{
		"list":          err,
		"read":          as.GetKind(t.Context(), controller.Runs, b, name, nil),
		"stop":          as.PatchKind(t.Context(), controller.Runs, b, name, false, map[string]any{"spec": map[string]any{"stop": true}}, nil),
		"delete":        as.DeleteKind(t.Context(), controller.Runs, b, name, bUID),
		"create":        as.CreateKind(t.Context(), controller.Runs, b, map[string]any{"apiVersion": "aviary.iraven.io/v1alpha1", "kind": "Run", "metadata": map[string]any{"name": "mine"}}, nil),
		"open":          as.CreateKind(t.Context(), accesses, b, access("mine", a, name, bUID, "x"), nil),
		"create secret": as.CreateKind(t.Context(), secrets, b, secret("mine", "Opaque"), nil),
		"read secret":   as.GetKind(t.Context(), secrets, b, "mine", nil),
		"assignment":    as.GetKind(t.Context(), controller.Assignments, a, controller.NameOf(long), nil),
	} {
		require.ErrorIs(t, err, kube.ErrRefused, what)
	}
	// The account of the controller itself reaches neither runs nor Secrets, and no token of an account that is not an owner's.
	require.ErrorIs(t, w.Kube.GetKind(t.Context(), controller.Runs, b, name, nil), kube.ErrRefused)
	require.ErrorIs(t, w.Kube.GetKind(t.Context(), secrets, b, "mine", nil), kube.ErrRefused)
	for namespace, account := range map[string]string{b: "default", "team": "default", "aviary-system": "aviary-operator"} {
		require.ErrorIs(t, w.Kube.CreateKind(t.Context(), kube.Kind{Version: "v1", Plural: "serviceaccounts/" + account + "/token"}, namespace,
			map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "metadata": map[string]any{}, "spec": map[string]any{"expirationSeconds": 600}}, nil),
			kube.ErrRefused, namespace)
	}

	// At the core of the base, through the relay, with the real token of the first owner.
	identity, err := os.ReadFile(os.Getenv("CORE_IDENTITY"))
	require.NoError(t, err)
	sessions, err := controller.OpenSessions(t.Context(), w.Owners, identity)
	require.NoError(t, err)
	defer sessions.Close()
	base, key, err := sessions.Of(a)
	require.NoError(t, err)
	require.NoError(t, as.CreateKind(t.Context(), accesses, a, access("proof", a, controller.NameOf(long), aUID, key), nil))
	require.Eventually(t, func() bool { _, err := base.Get(t.Context(), aID); return err == nil }, time.Minute, time.Second, "its own run")
	_, err = base.Get(t.Context(), bID)
	require.Error(t, err)
	_, err = base.Result(t.Context(), bID)
	require.Error(t, err)
	_, err = base.Program(t.Context(), bID, 0, 0)
	require.Error(t, err)
	_, known, err := base.Wrote(t.Context(), bID)
	require.Error(t, err)
	require.False(t, known)

	i.until("those of the second end well", 6*time.Minute, func() bool { return i.states(other)[string(domain.Completed)] == 2 })
	i.until("the long one ends well", 14*time.Minute, func() bool { return i.states([]string{long})[string(domain.Completed)] == 1 })
	i.person = one
	said, gaps := i.output(long)
	require.Empty(t, gaps)
	require.Equal(t, map[string]string{"stdout": "begin\nend\n"}, said)

	// Nothing in the cluster says who they are, and no token is written down.
	everything := kubectl(t, "", "get", "-A", "-o", "json",
		"namespaces,configmaps,rolebindings,serviceaccounts,resourcequotas,events,owners.gleipnir.iraven.io,assignments.gleipnir.iraven.io,members.gleipnir.iraven.io,runs.aviary.iraven.io,runaccesses.aviary.iraven.io")
	logs := kubectl(t, "", "-n", home, "logs", "-l", "app=gleipnir-controller", "--tail", "-1")
	for _, person := range []string{one, two} {
		require.NotContains(t, everything+logs, person)
		require.NotContains(t, strings.ToLower(everything), controller.NameOf(person))
	}
	// Every token of the cluster begins like this.
	require.NotContains(t, logs, "eyJ")
	for _, space := range []string{a, b} {
		require.NotContains(t, kubectl(t, "", "-n", space, "get", "-o", "json", "secrets,configmaps,assignments.gleipnir.iraven.io,runs.aviary.iraven.io,runaccesses.aviary.iraven.io"), "eyJ")
	}
}

var accesses = kube.Kind{Group: "aviary.iraven.io", Version: "v1alpha1", Plural: "runaccesses"}

func access(name, by, run, uid, key string) map[string]any {
	return map[string]any{"apiVersion": "aviary.iraven.io/v1alpha1", "kind": "RunAccess", "metadata": map[string]any{"name": name},
		"spec": map[string]any{"createdBy": owners.User(by), "run": map[string]string{"name": run, "uid": uid}, "publicKey": key, "role": "use", "validMinutes": 15}}
}
