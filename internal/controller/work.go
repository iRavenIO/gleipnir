package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
)

// baseLevels are the names that the base has for the levels. A level that is not here cannot be had on a cluster yet.
var baseLevels = map[string]string{domain.LevelNormal: "container"}

// Work brings assignments to their end. It keeps nothing in memory: each step follows from the objects, and can be done twice.
type Work struct {
	// Kube is the controller's own client: for its own kinds and for the policy of the base. All that belongs to an owner goes through the
	// client of that owner.
	Kube   *kube.Client
	Owners *owners.Owners
	Clock  clock.Clock
	// Files carries the folder in and the result out. Without it no run has either.
	Files Carrier
	// Keep says whether the leader counted on a run here, under this number, a moment ago. Nothing is made without it. Without Keep there is no
	// leader to ask.
	Keep func(run, number string) bool
}

// Carrier does work that takes longer than a step. Each call begins it, or says how far it is, and never waits for it.
type Carrier interface {
	// Folder fetches the folder of a run and gives it in the form of the base. Nil: it is not there yet.
	Folder(a Assignment) (*BaseFolder, error)
	// Bring gives the folder to a run that waits for it. Once it did, a repeat does nothing.
	Bring(a Assignment, uid, id string)
	// Equip gives the credential of a run to its gateway, before the program begins. Once it did, a repeat does nothing. cause says why the
	// run can have none.
	Equip(a Assignment, uid, id, digest string) (cause string)
	// Result brings the result of a run that ended to the installation. lost says what of it is not kept.
	Result(a Assignment, uid, id string) (lost string, done bool)
	// Output brings the output of a run to the installation while it runs, and over says that it has ended. It is done when the
	// installation has all. lost says what of it is not kept.
	Output(a Assignment, uid, id string, over bool) (lost string, done bool)
	// Calls follows the calls that leave a run until its log is at its end and the installation has all of them.
	Calls(a Assignment, uid, id string) (done bool)
	// Began tells of a run that ended whether its program was ever started.
	Began(a Assignment, uid, id string) (began, known, done bool)
	// Stop asks the base to end the program of a run and to keep its result. failed: it does not.
	Stop(a Assignment, uid, id string) (failed bool)
	// Forget ends all work for a run.
	Forget(run string)
}

// bringWithin is how long after the last moment for making it a run may wait for its folder.
const bringWithin = 30 * time.Minute

// Step looks at the assignment of a run and does the one thing that comes next.
func (w *Work) Step(ctx context.Context, namespace, run string) (Assignment, error) {
	var a Assignment
	if err := w.Kube.GetKind(ctx, Assignments, namespace, NameOf(run), &a); err != nil {
		return a, err
	}
	if a.Status.State == Ended || a.Status.State == Reported {
		return a, nil
	}
	as := w.Owners.As(namespace)
	var r baseRun
	err := as.GetKind(ctx, Runs, namespace, a.Meta.Name, &r)
	switch {
	case errors.Is(err, kube.ErrNotFound) && a.Status.Object != "":
		cause := "The object of the run is gone from the cluster, and the end of the run with it."
		if a.Status.Ending != "" {
			cause = a.Status.Ending
		}
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: cause})
	case errors.Is(err, kube.ErrNotFound):
		return w.make(ctx, as, a)
	case err != nil:
		return a, err
	}
	return w.follow(ctx, as, a, r)
}

// make creates the run of the base, or ends an assignment that cannot have one.
func (w *Work) make(ctx context.Context, as *kube.Client, a Assignment) (Assignment, error) {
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
	if !slices.Contains(p.images(), a.Spec.Image) {
		return w.end(ctx, a, End{State: domain.Failed, Cause: "image_not_offered: this cluster does not offer the image " + a.Spec.Image + "."})
	}
	var folder *BaseFolder
	if a.Spec.Folder != nil {
		if folder, err = w.Files.Folder(a); err != nil {
			return w.end(ctx, a, End{State: domain.Failed, Cause: err.Error()})
		}
		if folder == nil {
			return a, nil
		}
	}
	in := baseRun{APIVersion: baseGroup + "/v1alpha1", Kind: "Run",
		Meta: kube.Meta{Name: a.Meta.Name, Namespace: a.Meta.Namespace, Annotations: map[string]string{numberNote: a.Spec.Number}},
		Spec: baseSpec{CreatedBy: owners.User(a.Meta.Namespace), Program: baseProgram{Kind: baseCommand, Argv: a.Spec.Command}, Interaction: "none", Life: "task",
			Level: level, Image: a.Spec.Image,
			// The base counts in minutes. The controller holds the seconds, and this is for a cluster without a controller.
			Settings: map[string]any{"run.maxMinutes": (a.Spec.TimeSeconds + 59) / 60}}}
	if folder != nil {
		in.Spec.Inputs = &baseInputs{Files: folder}
	}
	if a.Spec.Installation != "" {
		if w.Files == nil {
			return w.end(ctx, a, End{State: domain.Failed, Cause: "This cluster cannot give a run a credential."})
		}
		var rules []baseRule
		if in.Spec.Secrets, rules, err = reaches(a.Spec.Installation); err != nil {
			return w.end(ctx, a, End{State: domain.Failed, Cause: err.Error()})
		}
		in.Spec.Settings["run.network.allow"] = rules
	}
	if w.Files != nil {
		in.Spec.Results = &baseResults{Changes: true}
		for _, o := range a.Spec.Outputs {
			in.Spec.Results.Outputs = append(in.Spec.Results.Outputs, baseDir+"/"+o)
		}
	}
	if in.Spec.Secrets != nil {
		if in.Spec.RequestDigest, err = digestOf(in.Spec); err != nil {
			return a, err
		}
	}
	// The token comes before the last look at the leader's word, and the create has no other one: a create that is held up after this does not
	// outlive the token.
	token, err := as.Token()
	if err != nil {
		return a, err
	}
	if w.Keep != nil && !w.Keep(a.Spec.Run, a.Spec.Number) {
		return a, nil
	}
	once := *as
	once.Token = func() (string, error) { return token, nil }
	var r baseRun
	if err := once.CreateKind(ctx, Runs, a.Meta.Namespace, in, &r); err != nil {
		// Also when it exists, or when nobody knows: the next step finds it.
		return a, err
	}
	return w.follow(ctx, as, a, r)
}

func (w *Work) follow(ctx context.Context, as *kube.Client, a Assignment, r baseRun) (Assignment, error) {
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
		if err := as.DeleteKind(ctx, Runs, a.Meta.Namespace, a.Meta.Name, r.Meta.UID); err != nil {
			return a, err
		}
		return w.end(ctx, a, End{State: domain.Interrupted, Cause: "The database of the cluster went back. The run was ended, and it is not known what it did."})
	}
	if end := endOf(r, a); end != nil {
		if w.Files == nil {
			return w.end(ctx, a, *end)
		}
		if !ran(r) {
			// A run that somebody ended, or that the cluster refused, has its cause already.
			if end.State != domain.Interrupted || r.Status.ID == "" || a.Status.Ending != "" || r.Status.End == nil || r.Status.End.Reason == "time_limit" {
				return w.end(ctx, a, *end)
			}
			began, known, done := w.Files.Began(a, r.Meta.UID, r.Status.ID)
			switch {
			case !done:
				return a, nil
			case known && !began:
				return w.end(ctx, a, End{State: domain.Failed, Cause: neverBegan(r) + end.Cause})
			case !known:
				return w.end(ctx, a, *end)
			}
		}
		lost, done := w.Files.Result(a, r.Meta.UID, r.Status.ID)
		lostOutput, told := w.Files.Output(a, r.Meta.UID, r.Status.ID, true)
		if counted := w.Files.Calls(a, r.Meta.UID, r.Status.ID); !done || !told || !counted {
			return a, nil
		}
		if lost != "" && end.State == domain.Completed {
			end.State = domain.Failed
		}
		end.Cause += lost + lostOutput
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
		case a.Spec.Folder != nil && next.StartedAt == nil && w.Clock.Now().Sub(a.Spec.MakeBefore) >= bringWithin:
			next.Ending = "The folder could not be brought to the cluster in time."
		case a.Spec.Installation != "" && next.StartedAt == nil && w.Clock.Now().Sub(a.Spec.MakeBefore) >= bringWithin:
			next.Ending = "The credential of the run could not be brought to its gateway in time."
		}
	}
	if next != a.Status {
		// The cause is kept before the run is touched.
		return w.say(ctx, a, next)
	}
	if w.Files != nil && r.Status.ID != "" {
		w.Files.Output(a, r.Meta.UID, r.Status.ID, false)
		w.Files.Calls(a, r.Meta.UID, r.Status.ID)
	}
	if a.Spec.Installation != "" && next.Ending == "" && r.Status.State == "waiting" {
		if cause := w.Files.Equip(a, r.Meta.UID, r.Status.ID, r.Spec.RequestDigest); cause != "" {
			next.Ending = cause
			return w.say(ctx, a, next)
		}
	}
	if a.Spec.Folder != nil && next.Ending == "" && r.Status.State == "waiting" {
		w.Files.Bring(a, r.Meta.UID, r.Status.ID)
	}
	if next.Ending != "" && r.Meta.Deleted == nil {
		if next.StartedAt == nil {
			// The base ends a run that has not begun, and the object stays: a create that comes late finds the name taken.
			if r.Spec.Stop {
				return a, nil
			}
			return a, as.PatchKind(ctx, Runs, a.Meta.Namespace, a.Meta.Name, false, map[string]any{"spec": map[string]any{"stop": true}}, nil)
		}
		if w.Files != nil && !w.Files.Stop(a, r.Meta.UID, r.Status.ID) {
			return a, nil
		}
		// The base ends the program of a run that is deleted, and the object goes when nothing of the run is left.
		return a, as.DeleteKind(ctx, Runs, a.Meta.Namespace, a.Meta.Name, r.Meta.UID)
	}
	return a, nil
}

// ran tells whether the program began. The base writes no start of a run that was over before it looked.
func ran(r baseRun) bool {
	return r.Status.StartedAt != nil || r.Status.End != nil && r.Status.End.Reason == "exited"
}

// neverBegan is the cause of a run whose program was never started. The base tells no reason for it.
func neverBegan(r baseRun) string {
	image := "its image"
	if r.Status.Image.Name != "" {
		image = "the image " + r.Status.Image.Name
	}
	return "The program never started: the cluster could not pull " + image + ", or had no room for the run. "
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

// remove deletes the run of the base that has a name, as its owner, if there is one.
func (w *Work) remove(ctx context.Context, space, name string) error {
	as := w.Owners.As(space)
	var r baseRun
	err := as.GetKind(ctx, Runs, space, name, &r)
	if err == nil && r.Meta.Deleted == nil {
		err = as.DeleteKind(ctx, Runs, space, name, r.Meta.UID)
	}
	if errors.Is(err, kube.ErrNotFound) {
		return nil
	}
	return err
}

// Levels are the names that the base has for the levels of runs.
func Levels() map[string]string { return maps.Clone(baseLevels) }

func (w *Work) policy(ctx context.Context) (p basePolicy, err error) {
	return p, w.Kube.GetKind(ctx, Policies, "", "aviary", &p)
}

// images are the names of the images that the cluster has for commands.
func (p basePolicy) images() []string {
	out := []string{}
	for _, i := range p.Spec.Images {
		if slices.Contains(i.For, baseCommand) && domain.ImageAllowed(i.Name) && len(out) < domain.MostImages {
			out = append(out, i.Name)
		}
	}
	return out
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
