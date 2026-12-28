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

// spread is the time between two objects of a run that made n of them, so that a long run does not make very many.
func spread(n int) time.Duration {
	switch {
	case n < 100:
		return flushEvery
	case n < 1000:
		return time.Second
	}
	return 5 * time.Second
}

// trip is one run on its way.
type trip struct {
	m      *Member
	run    domain.Run
	member string
	// on is the placement, and state and position are those of the last event that is kept.
	on       domain.Placement
	state    domain.State
	position int64
	// leftOut is how many bytes of output are nowhere.
	leftOut int64
	doubt   *domain.Doubt
	// found says that the run is not in the log of this copy: it was read from the database, and its output is not known.
	found bool
	// cancel ends the run for a reason. here ends with leave, when this copy must let go of all its runs.
	cancel context.CancelCauseFunc
	here   context.Context
	leave  context.CancelFunc
	// exit is the status of a command that ended by itself.
	exit *int64
	// slot says that the run has one of the slots of the copy; the lock of m guards it.
	slot bool
}

// follow places a queued run here and drives it to its end.
func (m *Member) follow(ctx context.Context, t *trip) {
	t.on = m.enter(t)
	if err := m.Store.PlaceInside(ctx, m.Copy, t.on); err != nil {
		if errors.Is(err, store.ErrMoved) {
			m.forget(t.run.ID)
		} else {
			logx.Event(ctx, "follow.not_placed", logx.ErrorKind("store"))
		}
		return
	}
	t.state, t.position = domain.Preparing, 2
	if t.run.Inputs.Workspace != nil {
		// Nobody needs the archive after the run. What is left here goes with the other files of the run.
		defer func() { _ = files.RemoveAll(t.here, m.Files, files.Input(files.OfRun(t.run), domain.Workspace)) }()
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
	out := &output{now: func() int64 { return m.Store.Clock.Now().UnixMilli() }}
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
	work, err := m.Place.Start(ctx, job)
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
	say := saying{t: t}
	tick := time.NewTicker(flushEvery)
	defer tick.Stop()
	var exit place.Exit
	for ended := false; !ended; {
		select {
		case <-tick.C:
			say.waiting = append(say.waiting, out.take(false)...)
			if !say.due() {
				continue
			}
			writing, stop := context.WithTimeout(t.here, t.m.Lost)
			err := say.next(writing)
			stop()
			if errors.Is(err, store.ErrNotPlaced) {
				cancel(errGone)
			}
		case exit = <-done:
			ended = true
		}
	}
	limit.Stop()
	why := context.Cause(ctx)
	say.waiting = append(say.waiting, out.take(true)...)
	for until := time.Now().Add(t.m.OutputIn); len(say.waiting) > 0; {
		err := t.write(ctx, say.next)
		if errors.Is(err, errFiles) {
			select {
			case <-time.After(tryAgain):
			case <-t.here.Done():
			}
			if t.here.Err() == nil && time.Now().Before(until) {
				continue
			}
		}
		if err != nil {
			// The end of the run is worth more than the rest of its output.
			break
		}
	}
	t.leftOut = out.left()
	say.giveUp()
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

// close ends a run of this copy whose way ended without its end being written.
func (m *Member) close(ctx context.Context, t *trip) {
	if err := t.write(ctx, func(ctx context.Context) error {
		now, err := m.Store.Run(ctx, t.run.Owner, t.run.ID)
		if err != nil {
			return err
		}
		if now == nil || now.State.Ended() || now.State == domain.Queued {
			return store.ErrMoved
		}
		l, err := m.Store.Log(ctx, t.run.ID)
		if err != nil {
			return err
		}
		// The answer to a change of the state may have been lost.
		if n := len(l.Marks); n > 0 && l.Marks[n-1].Position > t.position {
			t.position = l.Marks[n-1].Position
		}
		if t.state = now.State; t.found && t.state == domain.Running {
			last, err := files.LastPosition(ctx, m.Files, files.Pieces(files.OfRun(*now), t.on.Number))
			if err != nil {
				return errFiles
			}
			t.position = max(t.position, last)
		}
		return nil
	}); err != nil {
		if errors.Is(err, store.ErrMoved) {
			m.forget(t.run.ID)
		}
		return
	}
	_ = t.finish(ctx, domain.Interrupted, "The part of the runner that watched the run was lost, and the end of the run with it.")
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
	m := store.Move{Run: t.run.ID, From: t.state, To: to, On: t.on, Cause: cause, ExitStatus: t.exit, Position: t.position + 1}
	if t.state == domain.Running {
		m.Doubt = t.doubt
		if m.LeftOut = t.leftOut; m.LeftOut > 0 {
			m.Position++
		}
	}
	if t.found {
		m.Copy = t.m.Copy
	}
	err := t.write(ctx, func(ctx context.Context) error { return t.m.Store.Move(ctx, m) })
	if err == nil {
		t.state, t.position = to, m.Position
	}
	if err == nil && to.Ended() || errors.Is(err, store.ErrMoved) {
		t.m.forget(t.run.ID)
	}
	return err
}

// write tries until the database has it, until it says that the run is not placed so, until the object store refuses, or until the time Lost is over. It
// goes on when ctx has ended: the end of a run is written after it.
func (t *trip) write(ctx context.Context, do func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), t.m.Lost)
	defer cancel()
	for {
		err := do(ctx)
		if err == nil || errors.Is(err, store.ErrMoved) || errors.Is(err, store.ErrNotPlaced) || errors.Is(err, errFiles) {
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
