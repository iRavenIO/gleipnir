package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/odin/pkg/logx"
)

var (
	// ErrNotLeader says that the entry was not proposed.
	ErrNotLeader = errors.New("placement: not the leader")
	// ErrDoubt says that nobody knows whether the entry will stand in the log.
	ErrDoubt = errors.New("placement: nobody knows whether the entry stands")
	// ErrInvalid says that the entry has the wrong fields, or is too large.
	ErrInvalid = errors.New("placement: the entry is not valid")
	// ErrMember says that the log was begun by another member. A new round begins a new one.
	ErrMember = errors.New("placement: the log belongs to another member")
)

// Stores is where a log is kept. A raftstore.Store is one, and Memory gives one for tests and for the member of the kind fake.
type Stores interface {
	raft.LogStore
	raft.StableStore
	raft.SnapshotStore
	// Round is the one of the log, and Reset begins an empty log for a newer one, which has carry.
	Round() uint64
	Reset(round uint64, carry []byte) error
	Carried() []byte
	// Sweep deletes what a process that died has left behind.
	Sweep(ctx context.Context) error
	// Lost is closed when another process keeps the log.
	Lost() <-chan struct{}
	Close()
}

var _ Stores = (*raftstore.Store)(nil)

const (
	// A snapshot is taken when this many entries stand behind the last one. The library looks for it once or twice in lookEvery.
	snapshotAfter = 1000
	lookEvery     = 10 * time.Second
	// trailing is how many entries stay before a snapshot, for a member that is a little behind.
	trailing   = 256
	sweepEvery = 15 * time.Minute
)

// config is what tests change.
type config struct {
	*raft.Config
	sweepEvery time.Duration
}

// Log is the log of placements at one member.
type Log struct {
	stores  Stores
	round   uint64
	raft    *raft.Raft
	machine *machine
	applied chan Applied
	// ready is the term in which this member may lead, since everything before it is applied.
	ready atomic.Uint64
	ctx   context.Context
	stop  context.CancelFunc
	done  sync.WaitGroup
}

// Open starts the log for a round. It closes one of an older round, whose last count goes over into the new one. The stores belong to the log
// from here on, also after an error.
func Open(stores Stores, member string, round uint64) (*Log, error) {
	return open(stores, member, round, func(*config) {})
}

func open(stores Stores, member string, round uint64, change func(*config)) (*Log, error) {
	ctx, stop := context.WithCancel(context.Background())
	l := &Log{stores: stores, round: round, machine: newMachine(), applied: make(chan Applied), ctx: ctx, stop: stop}
	c := config{raft.DefaultConfig(), sweepEvery}
	c.SnapshotThreshold, c.SnapshotInterval, c.TrailingLogs = snapshotAfter, lookEvery, trailing
	change(&c)
	if err := l.start(member, c.Config); err != nil {
		l.Close()
		return nil, err
	}
	l.done.Go(l.pass)
	l.done.Go(l.lead)
	l.done.Go(l.watch)
	l.done.Go(func() { l.sweep(c.sweepEvery) })
	return l, nil
}

func (l *Log) start(member string, c *raft.Config) error {
	if l.stores.Round() < l.round {
		seen, err := lastSeen(l.stores)
		if err != nil {
			return err
		}
		if err := l.stores.Reset(l.round, []byte(seen)); err != nil {
			return err
		}
	}
	if l.stores.Round() != l.round {
		return raftstore.ErrRound
	}
	c.LocalID, c.Logger = raft.ServerID(member), hclog.NewNullLogger()
	// The address is in the log too, so it is made from the name of the member and never changes.
	address, way := raft.NewInmemTransport(raft.ServerAddress(member))
	last, err := l.stores.LastIndex()
	if err != nil {
		return err
	}
	kept, err := l.stores.List()
	if err != nil {
		return err
	}
	if last == 0 && len(kept) == 0 {
		us := raft.Configuration{Servers: []raft.Server{{ID: c.LocalID, Address: address}}}
		if err := raft.BootstrapCluster(c, l.stores, unborn{l.stores}, l.stores, way, us); err != nil {
			return err
		}
	}
	// The library may write the term while it starts, and then fenced holds still here.
	type started struct {
		raft *raft.Raft
		err  error
	}
	up := make(chan started, 1)
	go func() {
		r, err := raft.NewRaft(c, l.machine, l.stores, fenced{l.stores}, l.stores, way)
		up <- started{r, err}
	}()
	select {
	case is := <-up:
		if l.raft = is.raft; is.err != nil {
			return is.err
		}
	case <-l.stores.Lost():
		return raftstore.ErrLost
	}
	is := l.raft.GetConfiguration()
	if err := is.Error(); err != nil {
		return err
	}
	if all := is.Configuration().Servers; len(all) != 1 || all[0].ID != c.LocalID || all[0].Address != address {
		return ErrMember
	}
	return nil
}

// unborn hides the term from the library while the log is empty. The library writes the term before the first entry, and a process that dies
// between the two would leave a log that never begins. Nobody can have voted in an empty log.
type unborn struct{ raft.StableStore }

func (unborn) GetUint64([]byte) (uint64, error) { return 0, nil }

// fenced holds the library still when its term cannot be written, where the library would end the whole program at once. The store is lost then,
// and the one who opened the log ends it.
type fenced struct{ raft.StableStore }

func (f fenced) SetUint64(key []byte, val uint64) error {
	if err := f.StableStore.SetUint64(key, val); err != nil {
		select {}
	}
	return nil
}

// lastSeen reads the last count out of a log that does not run.
func lastSeen(s Stores) (string, error) {
	m := newMachine()
	kept, err := s.List()
	if err != nil {
		return "", err
	}
	next := uint64(0)
	if len(kept) > 0 {
		_, r, err := s.Open(kept[0].ID)
		if err != nil {
			return "", err
		}
		if err := m.Restore(r); err != nil {
			return "", err
		}
		next = kept[0].Index + 1
	}
	first, err := s.FirstIndex()
	if err != nil {
		return "", err
	}
	last, err := s.LastIndex()
	if err != nil {
		return "", err
	}
	for i := max(first, next); i != 0 && i <= last; i++ {
		var e raft.Log
		if err := s.GetLog(i, &e); err != nil {
			return "", err
		}
		if e.Type == raft.LogCommand {
			m.Apply(&e)
		}
	}
	if m.state.Seen == "" {
		// The log ended before it took over what the round before had given it.
		return string(s.Carried()), nil
	}
	return m.state.Seen, nil
}

// answer waits for the library. It can end without a word about what was under way.
func (l *Log) answer(f raft.Future) error {
	got := make(chan error, 1)
	go func() { got <- f.Error() }()
	select {
	case err := <-got:
		return err
	case <-l.ctx.Done():
	case <-l.stores.Lost():
	}
	return raft.ErrRaftShutdown
}

// lead waits, each time this member is elected, until all that was there before is applied.
func (l *Log) lead() {
	for {
		select {
		case <-l.ctx.Done():
			return
		case leads := <-l.raft.LeaderCh():
			if !leads {
				continue
			}
		}
		term := l.raft.CurrentTerm()
		if l.answer(l.raft.Barrier(0)) != nil {
			continue
		}
		if seen := l.stores.Carried(); len(seen) > 0 && l.Seen() == "" {
			if _, err := l.propose(Entry{Kind: Seen, Seen: string(seen)}); err != nil {
				continue
			}
		}
		l.ready.Store(term)
	}
}

// watch ends the log when another process keeps it.
func (l *Log) watch() {
	select {
	case <-l.stores.Lost():
		logx.Event(l.ctx, "placement.lost")
		_ = l.raft.Shutdown()
	case <-l.ctx.Done():
	}
}

// sweep deletes from time to time what a process before this one left behind, such as the pieces of a snapshot that it did not end.
func (l *Log) sweep(every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-l.stores.Lost():
			return
		case <-l.ctx.Done():
			return
		}
		if err := l.stores.Sweep(l.ctx); err != nil && l.ctx.Err() == nil {
			logx.Event(l.ctx, "placement.not_swept")
		}
	}
}

// pass hands on what is applied, in its order.
func (l *Log) pass() {
	defer close(l.applied)
	for {
		l.machine.mu.Lock()
		next := l.machine.queue
		l.machine.queue = nil
		l.machine.mu.Unlock()
		for _, a := range next {
			select {
			case l.applied <- a:
			case <-l.ctx.Done():
				return
			}
		}
		if len(next) > 0 {
			continue
		}
		select {
		case <-l.machine.wake:
		case <-l.ctx.Done():
			return
		}
	}
}

// Committed gives every entry when it counts. After a start it repeats what stands behind the newest snapshot, and nothing of what is in that
// snapshot. So a reader begins with Items when the log is open, and then follows: what it hears again has a position that Items showed already.
// Somebody must read it as long as the log is open.
func (l *Log) Committed() <-chan Applied { return l.applied }

// IsLeader says that this member may place: it is elected, and everything that was in the log before is applied.
func (l *Log) IsLeader() bool {
	return l.raft.State() == raft.Leader && l.ready.Load() == l.raft.CurrentTerm()
}

func (l *Log) Term() uint64 { return l.raft.CurrentTerm() }

func (l *Log) Round() uint64 { return l.round }

// Lost is closed when another process keeps the log. This one must end then.
func (l *Log) Lost() <-chan struct{} { return l.stores.Lost() }

// Propose brings an entry into the log and waits until it counts. Whether it changed something says Took: the first Placed of a run stands.
func (l *Log) Propose(e Entry) (Applied, error) {
	if !l.IsLeader() {
		return Applied{}, ErrNotLeader
	}
	return l.propose(e)
}

func (l *Log) propose(e Entry) (Applied, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return Applied{}, err
	}
	if !e.valid() || len(b) > MostBytes {
		return Applied{}, ErrInvalid
	}
	f := l.raft.Apply(b, 0)
	switch err := l.answer(f); {
	case errors.Is(err, raft.ErrNotLeader):
		return Applied{}, ErrNotLeader
	case err != nil:
		return Applied{}, fmt.Errorf("%w: %w", ErrDoubt, err)
	}
	return f.Response().(Applied), nil
}

// Items gives the runs that the log knows, in the order in which they were taken in.
func (l *Log) Items() []Item { return l.machine.all() }

// Number is that of the placement of a run.
func (l *Log) Number(i Item) domain.PlaceNumber { return number(l.round, i.Position) }

// Seen is the last count that an answer of the installation gave.
func (l *Log) Seen() string {
	l.machine.mu.RLock()
	defer l.machine.mu.RUnlock()
	return l.machine.state.Seen
}

// Patience gives how long a member goes on without a leader, and the largest value before it that one may still go by, or 0. Both are 0 in a
// log that never heard of it.
func (l *Log) Patience() (now, before time.Duration) {
	l.machine.mu.RLock()
	defer l.machine.mu.RUnlock()
	return time.Duration(l.machine.Patience) * time.Second, time.Duration(l.machine.Before) * time.Second
}

// Since is the moment from which the log is whole. It is zero while the log is empty.
func (l *Log) Since() time.Time {
	l.machine.mu.RLock()
	defer l.machine.mu.RUnlock()
	return l.machine.state.Since
}

// Close stops the log. What Propose did not answer yet is in doubt.
func (l *Log) Close() {
	l.stop()
	if l.raft != nil {
		over := make(chan struct{})
		go func() {
			_ = l.raft.Shutdown().Error()
			close(over)
		}()
		// A library that fenced holds still never ends.
		select {
		case <-over:
		case <-l.stores.Lost():
		}
	}
	l.done.Wait()
	l.stores.Close()
}
