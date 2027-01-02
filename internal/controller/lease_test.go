package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestLease_OneOfTwo(t *testing.T) {
	now := testkit.Clock(time.Now())
	s := kubetest.New(t, now)
	// The clock of the second copy is an hour behind. Only the time between two words counts.
	late := testkit.Clock(time.Now().Add(-time.Hour))
	pass := func(d time.Duration) { now.Add(d); late.Add(d) }
	one := &Lease{Kube: s.Pod().Client, Clock: now, Namespace: "test", Holder: "one"}
	two := &Lease{Kube: s.Pod().Client, Clock: late, Namespace: "test", Holder: "two"}
	take := func(l *Lease, want bool) {
		t.Helper()
		got, err := l.Take(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	take(one, true)
	take(two, false)
	for range 10 {
		pass(10 * time.Second)
		take(one, true)
		take(two, false)
	}
	// The first says nothing more.
	pass(leaseFor - time.Second)
	take(two, false)
	pass(time.Second)
	take(two, true)
	take(one, false)
	// A turn that is given back is free at once.
	two.Leave(t.Context())
	take(one, true)
	two.Leave(t.Context())
	take(two, false)
}

func TestLease_TheWorkEndsWithTheTurn(t *testing.T) {
	s := kubetest.New(t, testkit.Clock(time.Now()))
	l := &Lease{Kube: s.Pod().Client, Clock: clock.System{}, Namespace: "test", Holder: "one"}
	began := make(chan struct{})
	got := make(chan error, 1)
	go func() {
		got <- l.Run(t.Context(), func(ctx context.Context) error {
			close(began)
			<-ctx.Done()
			return nil
		})
	}()
	<-began
	s.Set("/apis/coordination.k8s.io/v1/namespaces/test/leases/gleipnir-controller", map[string]any{"metadata": map[string]any{"name": leaseName},
		"spec": map[string]any{"holderIdentity": "two"}})
	select {
	case err := <-got:
		require.ErrorIs(t, err, ErrTurnOver)
	case <-time.After(3 * renewEvery):
		t.Fatal("the work goes on")
	}
	// The word of the other copy stays.
	o := s.Read("/apis/coordination.k8s.io/v1/namespaces/test/leases/gleipnir-controller")
	require.Equal(t, "two", o["spec"].(map[string]any)["holderIdentity"])
}

func TestLease_WhatTheWorkSays(t *testing.T) {
	s := kubetest.New(t, testkit.Clock(time.Now()))
	l := &Lease{Kube: s.Pod().Client, Clock: clock.System{}, Namespace: "test", Holder: "one"}
	want := errors.New("no")
	require.ErrorIs(t, l.Run(t.Context(), func(context.Context) error { return want }), want)
	o := s.Read("/apis/coordination.k8s.io/v1/namespaces/test/leases/gleipnir-controller")
	require.Empty(t, o["spec"].(map[string]any)["holderIdentity"])
}
