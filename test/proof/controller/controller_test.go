//go:build proof

// Package controller tries the controller's work on the cluster of test/proof, with the rights and the rule of the chart.
package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
)

// space is the namespace of an owner of this test.
const space = "gl-assignmentsofthetest"

func work(t *testing.T) *controller.Work {
	t.Helper()
	ca, err := os.ReadFile(os.Getenv("CLUSTER_CA"))
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(ca))
	token, err := os.ReadFile(os.Getenv("CLUSTER_TOKEN"))
	require.NoError(t, err)
	web := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}}}
	k := &kube.Client{Server: os.Getenv("CLUSTER_SERVER"), HTTP: web, Namespace: home, Authority: ca, Token: func() (string, error) { return strings.TrimSpace(string(token)), nil }}
	return &controller.Work{Clock: clock.System{}, Kube: k, Owners: &owners.Owners{Kube: k, Self: account, Clock: clock.System{}}}
}

// owner makes the namespace of an owner, and waits until the cluster takes runs there: a quota that is new refuses them for a moment.
func owner(t *testing.T, w *controller.Work, space string) {
	t.Helper()
	require.NoError(t, w.Owners.Make(t.Context(), space))
	require.Eventually(t, func() bool {
		_, err := kube.ListKind[controller.Assignment](t.Context(), w.Owners.As(space), controller.Runs, space)
		return err == nil && kubectl(t, "", "-n", space, "get", "resourcequota", "owner", "-o", "jsonpath={.status.hard}") != ""
	}, time.Minute, time.Second)
}

func assign(t *testing.T, w *controller.Work, change func(*controller.AssignmentSpec)) string {
	t.Helper()
	s := controller.AssignmentSpec{Run: ids.New("run"), Number: "1.1", Level: domain.LevelNormal, Image: domain.ImageStandard,
		Command: []string{"sh", "-c", "true"}, TimeSeconds: 600, MakeBefore: time.Now().Add(10 * time.Minute)}
	change(&s)
	require.NoError(t, w.Kube.CreateKind(t.Context(), controller.Assignments, space, controller.NewAssignment(space, s), nil))
	return s.Run
}

// until steps from two copies by turns, so each thing is done twice, until the run has the state.
func until(t *testing.T, run string, state controller.State, copies ...*controller.Work) controller.AssignmentState {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Minute)
	defer stop()
	for i := 0; ; i++ {
		a, err := copies[i%len(copies)].Step(ctx, space, run)
		if err != nil {
			// The next step finds what is there.
			t.Log(err)
			require.False(t, errors.Is(err, kube.ErrRefused), "a right is missing, or a rule refuses the object")
		}
		if err == nil && a.Status.State == state {
			return a.Status
		}
		require.NotEqual(t, controller.Ended, a.Status.State, "%+v", a.Status.End)
		select {
		case <-ctx.Done():
			require.Fail(t, "the run does not get on", "%+v", a.Status)
		case <-time.After(time.Second):
		}
	}
}

// TestAssignment does the steps itself, so it runs while no copy of the command is there.
func TestAssignment(t *testing.T) {
	w := work(t)
	owner(t, w, space)
	t.Run("ends well", func(t *testing.T) {
		run := assign(t, w, func(*controller.AssignmentSpec) {})
		require.Equal(t, domain.Completed, until(t, run, controller.Ended, w, work(t)).End.State)
	})
	t.Run("a status", func(t *testing.T) {
		run := assign(t, w, func(s *controller.AssignmentSpec) { s.Command = []string{"sh", "-c", "exit 3"} })
		require.Equal(t, "The command ended with the status 3.", until(t, run, controller.Ended, w).End.Cause)
	})
	t.Run("stop", func(t *testing.T) {
		run := assign(t, w, func(s *controller.AssignmentSpec) { s.Command = []string{"sleep", "600"} })
		until(t, run, controller.Started, w)
		stop := map[string]any{"spec": map[string]any{"stop": domain.StoppedCause}}
		require.NoError(t, w.Kube.PatchKind(t.Context(), controller.Assignments, space, controller.NameOf(run), false, stop, nil))
		began := time.Now()
		require.Equal(t, domain.StoppedCause, until(t, run, controller.Ended, w).End.Cause)
		t.Logf("the stop took %s", time.Since(began).Round(time.Second))
		back := map[string]any{"spec": map[string]any{"stop": "another cause"}}
		require.ErrorIs(t, w.Kube.PatchKind(t.Context(), controller.Assignments, space, controller.NameOf(run), false, back, nil), kube.ErrRefused)
	})
	t.Run("the limit", func(t *testing.T) {
		run := assign(t, w, func(s *controller.AssignmentSpec) { s.Command, s.TimeSeconds = []string{"sleep", "600"}, 5 })
		require.Contains(t, until(t, run, controller.Ended, w).End.Cause, "its time limit of 5 seconds")
	})
	t.Run("refused by name", func(t *testing.T) {
		run := assign(t, w, func(s *controller.AssignmentSpec) { s.Level = domain.LevelIsolated })
		require.Contains(t, until(t, run, controller.Ended, w).End.Cause, "level_unavailable")
		run = assign(t, w, func(s *controller.AssignmentSpec) { s.Image = "other" })
		require.Contains(t, until(t, run, controller.Ended, w).End.Cause, "image_not_offered")
	})
}
