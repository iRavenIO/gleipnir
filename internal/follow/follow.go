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

// Member is the member that lives inside this program: it takes runs in, places them through a log in memory, and starts each.
// One copy of the program at a time speaks for it. The others wait until that one is gone, and never touch the runs that it had.
type Member struct {
	// Copy names this copy of the program.
	Copy  string
	Store *store.Store
	Place place.Place
	Files files.Store
	// Row is the member in the table; it is made at the start if it is not there.
	Row store.Place
	// AtOnce is how many runs this copy drives at once.
	AtOnce int
	// Every is the time between two looks at the queue, and Lost the time without a call after which another copy may speak.
	Every, Lost time.Duration
	// Patience is how long a run waits for the next part of its inputs, and InputsIn how long for all of them.
	Patience, InputsIn time.Duration
	// OutputIn is how long the end of a run waits for the object store to take the rest of the output, and ResultIn how
	// long the result may take.
	OutputIn, ResultIn time.Duration

	mu sync.Mutex
	// log holds what this copy placed and what has no end yet, and last is the position of its last entry. mine are those of the
	// runs that are on their way.
	log  map[string]*trip
	last int64
	mine map[string]*trip
	// busy counts the runs that have one of the AtOnce slots, ready those that wait for one with all their inputs, and
	// waiting those that wait for inputs.
	busy, ready, waiting int

	// id is that of the member while this copy speaks for it.
	id     string
	called time.Time
	made   bool
	// guard ends the runs of this copy unless a call puts it off.
	guard *time.Timer
	work  sync.WaitGroup
}

// mostWaiting is how many runs of one copy wait for their inputs at once. The others with inputs wait in the queue.
const mostWaiting = 100

// The reasons to end a run before its command ends.
var (
	errTime = errors.New("the run reached its time limit")
	errDown = errors.New("the runner was shut down")
	errGone = errors.New("another copy speaks for the member")
)

// stopped is the cause of a run that somebody asked to stop.
type stopped string

func (s stopped) Error() string { return string(s) }

// Run works until ctx ends. Then it ends its runs, writes that down and returns.
func (m *Member) Run(ctx context.Context) {
	m.log, m.mine = map[string]*trip{}, map[string]*trip{}
	m.work.Go(func() { m.clean(ctx) })
	m.work.Go(func() { m.moveOld(ctx) })
	t := time.NewTicker(m.Every)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := m.look(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "follow.look_failed", logx.ErrorKind("store"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
	m.end(errDown)
	m.work.Wait()
	if m.guard != nil {
		m.guard.Stop()
	}
	if m.id != "" {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), silentIn)
		defer cancel()
		if err := m.Store.Silent(ctx, m.Copy); err != nil {
			logx.Event(ctx, "follow.not_silent", logx.ErrorKind("store"))
		}
	}
}

// silentIn is how long the last word of a copy may take. Without it another copy waits for the time Lost.
const silentIn = 2 * time.Second

func (m *Member) end(why error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, t := range m.mine {
		t.cancel(why)
		t.leave()
	}
}

func (m *Member) driving(run string) *trip {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mine[run]
}

func (m *Member) room() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.AtOnce - m.busy - m.ready
}

// mayWait tells whether this copy takes one more run that waits for its inputs.
func (m *Member) mayWait() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.waiting < mostWaiting
}

func (m *Member) look(ctx context.Context) error {
	// A store that hangs must not hide that this copy could not call.
	ctx, stopLook := context.WithTimeout(ctx, m.Lost/3)
	defer stopLook()
	if err := m.speak(ctx); err != nil {
		return err
	}
	// The way of these ended before the database answered, so their end is still to be written, whoever speaks now.
	for _, t := range m.unfinished() {
		m.drive(ctx, t.run, t, m.close)
	}
	if m.id == "" {
		return nil
	}
	if err := m.Store.StopOrphans(ctx); err != nil {
		return err
	}
	open, err := m.Store.Inside(ctx, m.id, m.Copy)
	if err != nil {
		return err
	}
	for _, p := range open {
		if !m.has(p.Run) {
			// It was placed by a write whose answer came too late, so nothing of it was started.
			m.drive(ctx, domain.Run{ID: p.Run, Owner: p.Owner}, &trip{on: p.Placement, found: true}, m.close)
		} else if t := m.driving(p.Run); p.Stop != "" && t != nil {
			t.cancel(stopped(p.Stop))
		}
	}
	if room := m.room(); room > 0 {
		queued, err := m.Store.InQueue(ctx, m.id, m.mayWait(), room)
		if err != nil {
			return err
		}
		for _, r := range queued {
			m.drive(ctx, r, nil, m.follow)
		}
	}
	return nil
}

// has tells whether a run stands in the log.
func (m *Member) has(run string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.log[run] != nil
}

func (m *Member) unfinished() (out []*trip) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, t := range m.log {
		if m.mine[id] == nil {
			out = append(out, t)
		}
	}
	return out
}

// speak calls for the member. Without a call for the time Lost another copy speaks, so the guard ends the runs of this one before that,
// whatever the database does meanwhile.
func (m *Member) speak(ctx context.Context) error {
	if !m.made {
		if err := m.Store.EnsurePlace(ctx, m.Row); err != nil {
			return err
		}
		m.made = true
	}
	if !m.called.IsZero() && time.Since(m.called) < m.Lost/6 {
		return nil
	}
	now := time.Now()
	id, last, err := m.Store.Speak(ctx, m.Row.Name, m.Copy, m.Lost)
	if err != nil {
		return err
	}
	if m.called = now; id == "" {
		if m.id != "" {
			m.id = ""
			m.end(errGone)
		}
		return nil
	}
	m.id = id
	m.mu.Lock()
	m.last = max(m.last, last)
	m.mu.Unlock()
	left := time.Until(now.Add(m.Lost * 2 / 3))
	if m.guard == nil {
		m.guard = time.AfterFunc(left, func() { m.end(errGone) })
	} else {
		m.guard.Reset(left)
	}
	return nil
}

// enter puts a run into the log and gives its placement.
func (m *Member) enter(t *trip) domain.Placement {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.last++
	m.log[t.run.ID] = t
	return domain.Placement{Number: domain.PlaceNumber{Position: m.last}, Run: t.run.ID, Member: t.member}
}

// forget removes a run from the log: its end is written, or it is not placed here.
func (m *Member) forget(run string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.log, run)
}

// drive sends a run on its way, unless it is on its way: what was read of it may be older than that. was is its earlier way here, if
// it had one.
func (m *Member) drive(ctx context.Context, r domain.Run, was *trip, how func(context.Context, *trip)) {
	// The run outlives ctx by the time it takes to write its end down.
	own, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	here, leave := context.WithCancel(context.WithoutCancel(ctx))
	t := &trip{m: m, run: r, member: m.id, state: r.State, cancel: cancel, here: here, leave: leave, slot: true}
	if was != nil {
		t.on, t.position, t.leftOut, t.doubt, t.found = was.on, was.position, was.leftOut, was.doubt, was.found
	}
	m.mu.Lock()
	if m.mine[r.ID] != nil {
		m.mu.Unlock()
		cancel(nil)
		leave()
		return
	}
	m.mine[r.ID] = t
	m.busy++
	m.mu.Unlock()
	m.work.Go(func() {
		defer func() {
			m.mu.Lock()
			delete(m.mine, r.ID)
			if t.slot {
				m.busy--
			}
			m.mu.Unlock()
			cancel(nil)
			leave()
		}()
		how(own, t)
	})
}
