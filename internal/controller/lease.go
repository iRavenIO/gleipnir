package controller

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
)

const (
	leaseName = "gleipnir-controller"
	// leaseFor is how long a copy that says nothing keeps its turn, renewEvery the time between two words, and giveUp when a copy that
	// cannot say a word ends by itself: before another one begins.
	leaseFor   = 15 * time.Second
	renewEvery = 3 * time.Second
	giveUp     = 10 * time.Second
	microTime  = "2006-01-02T15:04:05.000000Z"
)

var leases = kube.Kind{Group: "coordination.k8s.io", Version: "v1", Plural: "leases"}

// ErrTurnOver says that this copy could not keep its turn.
var ErrTurnOver = errors.New("controller: another copy may speak for the cluster now")

// Lease lets one of several copies work. It only keeps two from getting into each other's way: that no old copy writes is the work of the log.
type Lease struct {
	Kube      *kube.Client
	Clock     clock.Clock
	Namespace string
	// Holder is the name of this copy.
	Holder string

	// seen is the last word of another copy, and since the time here when it came. The clock of the other one has no part in it.
	seen  string
	since time.Time
}

type leaseObject struct {
	Meta kube.Meta `json:"metadata"`
	Spec struct {
		Holder *string `json:"holderIdentity"`
	} `json:"spec"`
}

// Take tries once to get or to keep the turn.
func (l *Lease) Take(ctx context.Context) (bool, error) {
	var is leaseObject
	err := l.Kube.GetKind(ctx, leases, l.Namespace, leaseName, &is)
	if errors.Is(err, kube.ErrNotFound) {
		err = l.Kube.CreateKind(ctx, leases, l.Namespace, map[string]any{"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
			"metadata": map[string]any{"name": leaseName}, "spec": l.word(l.Holder)}, nil)
		if errors.Is(err, kube.ErrExists) {
			return false, nil
		}
		return err == nil, err
	}
	if err != nil {
		return false, err
	}
	if h := is.Spec.Holder; h != nil && *h != "" && *h != l.Holder {
		now := l.Clock.Now()
		if l.seen != is.Meta.Version {
			l.seen, l.since = is.Meta.Version, now
		}
		if now.Sub(l.since) < leaseFor {
			return false, nil
		}
	}
	err = l.write(ctx, is.Meta.Version, l.Holder)
	if errors.Is(err, kube.ErrChanged) {
		return false, nil
	}
	return err == nil, err
}

func (l *Lease) word(holder string) map[string]any {
	return map[string]any{"holderIdentity": holder, "leaseDurationSeconds": int(leaseFor / time.Second), "renewTime": l.Clock.Now().UTC().Format(microTime)}
}

func (l *Lease) write(ctx context.Context, version, holder string) error {
	return l.Kube.PatchKind(ctx, leases, l.Namespace, leaseName, false,
		map[string]any{"metadata": map[string]any{"resourceVersion": version}, "spec": l.word(holder)}, nil)
}

// Leave gives the turn back, so that the next copy need not wait.
func (l *Lease) Leave(ctx context.Context) {
	var is leaseObject
	if l.Kube.GetKind(ctx, leases, l.Namespace, leaseName, &is) == nil && is.Spec.Holder != nil && *is.Spec.Holder == l.Holder {
		_ = l.write(ctx, is.Meta.Version, "")
	}
}

// Run waits for the turn, and calls do with a context that ends with it.
func (l *Lease) Run(ctx context.Context, do func(ctx context.Context) error) error {
	t := time.NewTicker(renewEvery)
	defer t.Stop()
	for {
		if mine, _ := l.Take(ctx); mine {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
	turn, over := context.WithCancelCause(ctx)
	defer over(nil)
	kept := make(chan struct{})
	go func() {
		defer close(kept)
		for last := l.Clock.Now(); ; {
			select {
			case <-turn.Done():
				return
			case <-t.C:
			}
			call, done := context.WithTimeout(turn, renewEvery)
			mine, err := l.Take(call)
			done()
			switch now := l.Clock.Now(); {
			case mine:
				last = now
			case err == nil || now.Sub(last) >= giveUp:
				over(ErrTurnOver)
				return
			}
		}
	}()
	err := do(turn)
	lost := errors.Is(context.Cause(turn), ErrTurnOver)
	over(nil)
	<-kept
	if lost {
		return ErrTurnOver
	}
	leave, done := context.WithTimeout(context.WithoutCancel(ctx), renewEvery)
	defer done()
	l.Leave(leave)
	return err
}
