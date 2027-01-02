package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
)

// baseLevels are the names that the base has for the levels. A level that is not here cannot be had on a cluster yet.
var baseLevels = map[string]string{domain.LevelNormal: "container"}

// Work brings assignments to their end. It keeps nothing in memory: each step follows from the objects, and can be done twice.
type Work struct {
	Kube  *kube.Client
	Clock clock.Clock
	// Name is the one by which the API server knows the controller. The base wants it in each run.
	Name string
}

// Step looks at the assignment of a run and does the one thing that comes next.
func (w *Work) Step(ctx context.Context, namespace, run string) (Assignment, error) {
	var a Assignment
	if err := w.Kube.GetKind(ctx, Assignments, namespace, NameOf(run), &a); err != nil {
		return a, err
	}
	if a.Status.State == Ended || a.Status.State == Reported {
		return a, nil
	}
	var r baseRun
	err := w.Kube.GetKind(ctx, Runs, namespace, a.Meta.Name, &r)
	switch {
	case errors.Is(err, kube.ErrNotFound) && a.Status.Object != "":
		cause := "The object of the run is gone from the cluster, and the end of the run with it."
		if a.Status.Ending != "" {
			cause = a.Status.Ending
		}
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: cause})
	case errors.Is(err, kube.ErrNotFound):
		return w.make(ctx, a)
	case err != nil:
		return a, err
	}
	return w.follow(ctx, a, r)
}

// make creates the run of the base, or ends an assignment that cannot have one.
func (w *Work) make(ctx context.Context, a Assignment) (Assignment, error) {
	if a.Spec.Stop != "" {
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: a.Spec.Stop})
	}
	if !w.Clock.Now().Before(a.Spec.MakeBefore) {
		return w.end(ctx, a, End{State: domain.Failed, Cause: "The cluster could not make the run in time."})
	}
	p, err := w.policy(ctx)
	if err != nil {
		return a, err
	}
	level, known := baseLevels[a.Spec.Level]
	if !known || !p.offers(level) {
		return w.end(ctx, a, End{State: domain.Failed, Cause: "level_unavailable: this cluster does not offer the level " + a.Spec.Level + "."})
	}
	if !slices.ContainsFunc(p.Spec.Images, func(i struct {
		Name string `json:"name"`
	}) bool {
		return i.Name == a.Spec.Image
	}) {
		return w.end(ctx, a, End{State: domain.Failed, Cause: "image_not_offered: this cluster does not offer the image " + a.Spec.Image + "."})
	}
	in := baseRun{APIVersion: baseGroup + "/v1alpha1", Kind: "Run",
		Meta: kube.Meta{Name: a.Meta.Name, Namespace: a.Meta.Namespace, Annotations: map[string]string{numberNote: a.Spec.Number}},
		Spec: baseSpec{CreatedBy: w.Name, Program: baseProgram{Kind: "command", Argv: a.Spec.Command}, Interaction: "none", Life: "task",
			Level: level, Image: a.Spec.Image,
			// The base counts in minutes. The controller holds the seconds, and this is for a cluster without a controller.
			Settings: map[string]any{"run.maxMinutes": (a.Spec.TimeSeconds + 59) / 60}}}
	var r baseRun
	if err := w.Kube.CreateKind(ctx, Runs, a.Meta.Namespace, in, &r); err != nil {
		// Also when it exists, or when nobody knows: the next step finds it.
		return a, err
	}
	return w.follow(ctx, a, r)
}

func (w *Work) follow(ctx context.Context, a Assignment, r baseRun) (Assignment, error) {
	if r.Meta.Annotations[numberNote] != a.Spec.Number {
		return w.end(ctx, a, End{State: domain.Failed, Cause: "The cluster has an object of this run that another placement made."})
	}
	if a.Status.Object == "" {
		return w.say(ctx, a, AssignmentState{State: Accepted, Object: r.Meta.UID})
	}
	if a.Status.Object != r.Meta.UID {
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: "The object of the run was replaced in the cluster."})
	}
	// The base gives a second id when the database of the cluster lost the state of the run. The program then begins once more.
	if was := a.Status.RunID; was != "" && r.Status.ID != was {
		if err := w.Kube.DeleteKind(ctx, Runs, a.Meta.Namespace, a.Meta.Name, r.Meta.UID); err != nil {
			return a, err
		}
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: "The database of the cluster went back. The run was ended, and it is not known what it did."})
	}
	if end := endOf(r, a); end != nil {
		return w.end(ctx, a, *end)
	}
	next := a.Status
	next.RunID = r.Status.ID
	if r.Status.StartedAt != nil && next.StartedAt == nil {
		next.State, next.StartedAt = Started, r.Status.StartedAt
	}
	if next.Ending == "" {
		switch {
		case a.Spec.Stop != "":
			next.Ending = a.Spec.Stop
		case next.StartedAt != nil && w.Clock.Now().Sub(*next.StartedAt) >= time.Duration(a.Spec.TimeSeconds)*time.Second:
			next.Ending = timeCause(a)
		}
	}
	if next != a.Status {
		// The cause is kept before the run is touched.
		return w.say(ctx, a, next)
	}
	if next.Ending != "" && r.Meta.Deleted == nil {
		// The base ends the program of a run that is deleted, and the object goes when nothing of the run is left.
		return a, w.Kube.DeleteKind(ctx, Runs, a.Meta.Namespace, a.Meta.Name, r.Meta.UID)
	}
	return a, nil
}

func timeCause(a Assignment) string {
	return fmt.Sprintf("The run reached its time limit of %d seconds and was ended.", a.Spec.TimeSeconds)
}

// endOf says how a run of the base ended, or nil while it has not.
func endOf(r baseRun, a Assignment) *End {
	switch r.Status.State {
	case "completed", "failed", "interrupted":
	default:
		return nil
	}
	if r.Status.End == nil {
		return &End{State: domain.Interrupted, Cause: "The cluster ended the run and gave no reason."}
	}
	end := r.Status.End
	switch end.Reason {
	case "exited":
		switch {
		case end.Signal != "":
			return &End{State: domain.Failed, Cause: "The command was ended by a signal: " + end.Signal + "."}
		case end.ExitStatus == nil:
			return &End{State: domain.Failed, Cause: "The command ended, and its status is not known."}
		case *end.ExitStatus != 0:
			return &End{State: domain.Failed, Cause: fmt.Sprintf("The command ended with the status %d.", *end.ExitStatus), ExitStatus: end.ExitStatus}
		}
		return &End{State: domain.Completed, Cause: "The command ended with the status 0.", ExitStatus: end.ExitStatus}
	case "time_limit":
		return &End{State: domain.Interrupted, Cause: timeCause(a)}
	}
	if a.Status.Ending != "" {
		return &End{State: domain.Interrupted, Cause: a.Status.Ending}
	}
	cause := "The cluster ended the run: " + end.Reason + "."
	if f := r.Status.Failure; f != nil {
		cause = "The cluster ended the run: " + f.Code + ": " + f.Message
	}
	if end.Reason == "not_started" {
		return &End{State: domain.Failed, Cause: cause}
	}
	return &End{State: domain.Interrupted, Cause: cause}
}

func (w *Work) end(ctx context.Context, a Assignment, e End) (Assignment, error) {
	next := a.Status
	now := w.Clock.Now().UTC().Truncate(time.Second)
	next.State, next.End, next.EndedAt = Ended, &e, &now
	return w.say(ctx, a, next)
}

// say writes the state of the version of the assignment that was read, and of no other. So the first end that is written stands.
func (w *Work) say(ctx context.Context, a Assignment, next AssignmentState) (Assignment, error) {
	var out Assignment
	err := w.Kube.PatchKind(ctx, Assignments, a.Meta.Namespace, a.Meta.Name, true,
		map[string]any{"metadata": map[string]string{"resourceVersion": a.Meta.Version}, "status": next}, &out)
	if err != nil {
		return a, err
	}
	return out, nil
}

func (w *Work) policy(ctx context.Context) (p basePolicy, err error) {
	return p, w.Kube.GetKind(ctx, Policies, "", "aviary", &p)
}

// offers tells whether the cluster has a level of the base.
func (p basePolicy) offers(level string) bool {
	for _, l := range p.Spec.Levels {
		if l.Name == level {
			return true
		}
	}
	return false
}
