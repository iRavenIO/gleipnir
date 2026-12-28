// Package follow drives runs from the queue to their end.
package follow

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/logx"
)

// Follower is one copy of the service. Several work side by side: each run has one follower at a time.
type Follower struct {
	ID    string
	Store *store.Store
	Place place.Place
	Files files.Store
	// Row is the place in the table; it is made at the start if it is not there.
	Row store.Place
	// AtOnce is how many runs this copy drives at once.
	AtOnce int
	// Every is the time between two looks at the queue, and Lost the time without a sign of life after which another
	// copy takes over the runs of this one.
	Every, Lost time.Duration
	// Patience is how long a run waits for the next part of its inputs, and InputsIn how long for all of them.
	Patience, InputsIn time.Duration
	// OutputIn is how long the end of a run waits for the object store to take the rest of the output, and ResultIn how
	// long the result may take.
	OutputIn, ResultIn time.Duration

	mu   sync.Mutex
	mine map[string]*trip
	// busy counts the runs that have one of the AtOnce slots, ready those that wait for one with all their inputs, and
	// waiting those that wait for inputs.
	busy, ready, waiting int

	seen   time.Time
	placed bool
	// guard ends the runs of this copy unless a sign of life puts it off.
	guard *time.Timer
	work  sync.WaitGroup
}

// mostWaiting is how many runs of one copy wait for their inputs at once. The others with inputs wait in the queue.
const mostWaiting = 100

// The reasons to end a run before its command ends.
var (
	errStop = errors.New("the owner of the run stopped it")
	errTime = errors.New("the run reached its time limit")
	errDown = errors.New("the runner was shut down")
	errGone = errors.New("the run has another follower")
)

// Run works until ctx ends. Then it ends its runs, writes that down and returns.
func (f *Follower) Run(ctx context.Context) {
	f.mine = map[string]*trip{}
	f.seen = time.Now()
	f.work.Go(func() { f.clean(ctx) })
	t := time.NewTicker(f.Every)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := f.look(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "follow.look_failed", logx.ErrorKind("store"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
	f.end(errDown)
	f.work.Wait()
	if f.guard != nil {
		f.guard.Stop()
	}
}

func (f *Follower) end(why error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.mine {
		t.cancel(why)
		t.leave()
	}
}

func (f *Follower) driving(run string) *trip {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mine[run]
}

func (f *Follower) room() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.AtOnce - f.busy - f.ready
}

// mayWait tells whether this copy takes one more run that waits for its inputs.
func (f *Follower) mayWait() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.waiting < mostWaiting
}

func (f *Follower) look(ctx context.Context) error {
	// A store that hangs must not hide that this copy could not sign.
	ctx, stopLook := context.WithTimeout(ctx, f.Lost/3)
	defer stopLook()
	if err := f.sign(ctx); err != nil {
		return err
	}
	if !f.placed {
		if err := f.Store.EnsurePlace(ctx, f.Row); err != nil {
			return err
		}
		f.placed = true
	}
	held, stop, err := f.Store.Held(ctx, f.ID)
	if err != nil {
		return err
	}
	for _, r := range held {
		if t := f.driving(r.ID); t == nil {
			// Its way ended before the store answered, so its end is still to be written.
			f.drive(ctx, r, f.close)
		} else if stop[r.ID] {
			t.cancel(errStop)
		}
	}
	if room := f.room(); room > 0 {
		left, err := f.Store.Adopt(ctx, f.ID, f.Row.Kind, f.Lost, room)
		for _, r := range left {
			f.drive(ctx, r, f.close)
		}
		if err != nil {
			return err
		}
	}
	if room := f.room(); room > 0 {
		queued, err := f.Store.InQueue(ctx, f.Row.Kind, f.mayWait(), room)
		if err != nil {
			return err
		}
		for _, r := range queued {
			f.drive(ctx, r, f.follow)
		}
	}
	return nil
}

// sign says that this copy lives. Without a sign for the time Lost another copy takes its runs, so the guard ends them
// before that, whatever the store does meanwhile.
func (f *Follower) sign(ctx context.Context) error {
	if time.Since(f.seen) < f.Lost/6 && f.placed {
		return nil
	}
	now := time.Now()
	if err := f.Store.Seen(ctx, f.ID); err != nil {
		return err
	}
	f.seen = now
	left := time.Until(now.Add(f.Lost * 2 / 3))
	if f.guard == nil {
		f.guard = time.AfterFunc(left, func() { f.end(errGone) })
	} else {
		f.guard.Reset(left)
	}
	return nil
}

// drive sends a run on its way, unless it is on its way: what was read of it may be older than that.
func (f *Follower) drive(ctx context.Context, r domain.Run, how func(context.Context, *trip)) {
	// The run outlives ctx by the time it takes to write its end down.
	own, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	here, leave := context.WithCancel(context.WithoutCancel(ctx))
	t := &trip{f: f, run: r, state: r.State, cancel: cancel, here: here, leave: leave, slot: true}
	f.mu.Lock()
	if f.mine[r.ID] != nil {
		f.mu.Unlock()
		cancel(nil)
		leave()
		return
	}
	f.mine[r.ID] = t
	f.busy++
	f.mu.Unlock()
	f.work.Go(func() {
		defer func() {
			f.mu.Lock()
			delete(f.mine, r.ID)
			if t.slot {
				f.busy--
			}
			f.mu.Unlock()
			cancel(nil)
			leave()
		}()
		how(own, t)
	})
}
