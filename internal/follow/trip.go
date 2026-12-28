package follow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/result"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	flushEvery = 200 * time.Millisecond
	tryAgain   = time.Second
)

// trip is one run on its way. position is that of its last event.
type trip struct {
	f        *Follower
	run      domain.Run
	state    domain.State
	position int64
	// cancel ends the run for a reason. here ends with leave, when this copy must let go of all its runs.
	cancel context.CancelCauseFunc
	here   context.Context
	leave  context.CancelFunc
	// exit is the status of a command that ended by itself.
	exit *int64
	// slot says that the run has one of the slots of the copy; the lock of f guards it.
	slot bool
}

// follow takes a run out of the queue and drives it to its end.
func (f *Follower) follow(ctx context.Context, t *trip) {
	err := f.Store.Move(ctx, store.Move{Run: t.run.ID, From: domain.Queued, To: domain.Preparing, Next: f.ID, Position: 2})
	if err != nil {
		if !errors.Is(err, store.ErrMoved) {
			logx.Event(ctx, "follow.not_taken", logx.ErrorKind("store"))
		}
		return
	}
	t.state, t.position = domain.Preparing, 2
	if t.run.Inputs.Workspace != nil {
		// Nobody needs the archive after the run. What is left here goes with the other files of the run.
		defer func() { _ = files.RemoveAll(t.here, f.Files, files.Input(files.OfRun(t.run), domain.Workspace)) }()
		if !t.await(ctx) {
			return
		}
	}
	if t.move(ctx, domain.Starting, "") != nil {
		return
	}
	if why := context.Cause(ctx); why != nil {
		_ = t.finish(ctx, domain.Interrupted, t.sentence(why))
		return
	}
	out := &output{now: func() int64 { return f.Store.Clock.Now().UnixMilli() }}
	job := place.Job{Run: t.run.ID, Image: t.run.Image, Command: t.run.Command, Output: out.write}
	if t.run.Inputs.Workspace != nil {
		job.Workspace = t.workspace
		switch {
		case t.run.IsReport():
			job.Workspace = t.reported
		case t.run.Set != "" && t.run.Number == 0:
			job.Workspace = t.planned
		}
	}
	work, err := f.Place.Start(ctx, job)
	if why := context.Cause(ctx); err != nil && why != nil {
		_ = t.finish(ctx, domain.Interrupted, t.sentence(why))
		return
	}
	if err != nil {
		_ = t.finish(ctx, domain.Failed, "The command could not be started: "+err.Error()+".")
		return
	}
	defer work.Close()
	t.watch(ctx, work, out)
}

func (t *trip) watch(ctx context.Context, work place.Work, out *output) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	limit := time.AfterFunc(time.Duration(t.run.Limits.TimeSeconds)*time.Second, func() { cancel(errTime) })
	defer limit.Stop()
	context.AfterFunc(ctx, work.Kill)
	done := make(chan place.Exit, 1)
	go func() { done <- work.Wait() }()

	if t.move(ctx, domain.Running, "") != nil {
		work.Kill()
		<-done
		return
	}
	var waiting []domain.Event
	tick := time.NewTicker(flushEvery)
	defer tick.Stop()
	var exit place.Exit
	for ended := false; !ended; {
		select {
		case <-tick.C:
			waiting = append(waiting, t.number(out.take(false))...)
			if len(waiting) == 0 {
				continue
			}
			first := oneWrite(waiting)
			writing, stop := context.WithTimeout(t.here, t.f.Lost)
			err := t.append(writing, first)
			stop()
			if err == nil {
				waiting = waiting[len(first):]
			}
			if errors.Is(err, store.ErrMoved) {
				cancel(errGone)
			}
		case exit = <-done:
			ended = true
		}
	}
	limit.Stop()
	why := context.Cause(ctx)
	waiting = append(append(waiting, t.number(out.take(true))...), t.number(out.gap())...)
	for until := time.Now().Add(t.f.OutputIn); len(waiting) > 0; {
		part := oneWrite(waiting)
		err := t.write(ctx, func(ctx context.Context) error { return t.append(ctx, part) })
		if errors.Is(err, errFiles) {
			select {
			case <-time.After(tryAgain):
			case <-t.here.Done():
			}
			if t.here.Err() != nil || time.Now().After(until) {
				// The end of the run is worth more than the rest of its output.
				leaveOut(waiting)
			}
			continue
		}
		if err != nil {
			return
		}
		waiting = waiting[len(part):]
	}
	if t.move(ctx, domain.Ending, "") != nil {
		return
	}
	lost := ""
	if exit.Signal == "" && why == nil {
		status := int64(exit.Status)
		t.exit = &status
	}
	switch err := t.collect(work, why); {
	case err == nil:
	case errors.Is(err, result.ErrTooLarge):
		lost = " Its changes are larger than the limit and were not kept."
	case errors.Is(err, errOutputs):
		lost = " Its named outputs are larger than the limit together and were not all kept."
	case errors.Is(err, errOutput):
		lost = " A named output is larger than 64 MiB and was not kept."
	default:
		lost = " Its result could not be kept."
	}
	switch {
	case why != nil:
		_ = t.finish(ctx, domain.Interrupted, t.sentence(why)+lost)
	case exit.Signal != "":
		_ = t.finish(ctx, domain.Failed, "The command was ended by a signal: "+exit.Signal+"."+lost)
	case exit.Status != 0 || lost != "":
		_ = t.finish(ctx, domain.Failed, fmt.Sprintf("The command ended with the status %d.", exit.Status)+lost)
	default:
		_ = t.finish(ctx, domain.Completed, "The command ended with the status 0.")
	}
}

// close ends a run whose follower was lost. What the follower did not write is not known.
func (f *Follower) close(ctx context.Context, t *trip) {
	for errors.Is(f.closeOnce(ctx, t), store.ErrTaken) {
	}
}

func (f *Follower) closeOnce(ctx context.Context, t *trip) error {
	// Read again: the run may have ended since it was found, and a late write may have added an event.
	if err := t.write(ctx, func(ctx context.Context) error {
		now, err := f.Store.Run(ctx, t.run.Owner, t.run.ID)
		if err != nil {
			return err
		}
		if now == nil || now.State.Ended() {
			return store.ErrMoved
		}
		t.state = now.State
		t.position, err = f.Store.LastPosition(ctx, t.run.ID)
		return err
	}); err != nil {
		return err
	}
	return t.finish(ctx, domain.Interrupted, "The part of the runner that watched the run was lost, and the end of the run with it.")
}

func (t *trip) sentence(why error) string {
	switch {
	case errors.Is(why, errStop):
		return domain.StoppedCause
	case errors.Is(why, errTime):
		return fmt.Sprintf("The run reached its time limit of %d seconds and was ended.", t.run.Limits.TimeSeconds)
	case errors.Is(why, errDown):
		return "The runner was shut down, and the run was ended with it."
	}
	return "The runner lost its store for too long and ended the run."
}

func (t *trip) number(events []domain.Event) []domain.Event {
	for i := range events {
		t.position++
		events[i].Position = t.position
	}
	return events
}

// finish goes to an end, by way of `ending` where the command ran.
func (t *trip) finish(ctx context.Context, end domain.State, cause string) error {
	if t.state == domain.Running {
		if err := t.move(ctx, domain.Ending, ""); err != nil {
			return err
		}
	}
	err := t.move(ctx, end, cause)
	if err == nil {
		logx.Event(ctx, "run.ended", logx.ID(t.run.ID))
	}
	return err
}

func (t *trip) move(ctx context.Context, to domain.State, cause string) error {
	m := store.Move{Run: t.run.ID, From: t.state, To: to, Follower: t.f.ID, Next: t.f.ID, Cause: cause, ExitStatus: t.exit, Position: t.position + 1}
	err := t.write(ctx, func(ctx context.Context) error { return t.f.Store.Move(ctx, m) })
	if err == nil {
		t.state, t.position = to, t.position+1
	}
	return err
}

// write tries until the store has it, until the object store refuses, until another follower has the run, or until another one is about to take it. It
// goes on when ctx has ended: the end of a run is written after it.
func (t *trip) write(ctx context.Context, do func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), t.f.Lost)
	defer cancel()
	for {
		err := do(ctx)
		if err == nil || errors.Is(err, store.ErrMoved) || errors.Is(err, store.ErrTaken) || errors.Is(err, errFiles) {
			return err
		}
		select {
		case <-ctx.Done():
			logx.Event(ctx, "follow.not_written", logx.ErrorKind("store"))
			return err
		case <-time.After(tryAgain):
		}
	}
}
