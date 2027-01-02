// Package raftstore keeps the log, the term, the vote and the snapshots of github.com/hashicorp/raft in the database of the cluster, as
// objects behind its API server.
//
// One object, the head, names what counts. Entries and pieces of snapshots are in objects of their own, which are written once and never
// changed, and count only when the head names them. Every write of the head names the version that it replaces. Whoever begins to speak
// writes the head first, so that the one who spoke before fails at its next write.
package raftstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
)

var (
	// ErrLost says that this process has no right to speak any more, or does not know whether it has. The store does nothing after it.
	ErrLost = errors.New("raftstore: another one speaks, or nobody knows")
	// ErrRound says that the log belongs to a newer round than the one asked for.
	ErrRound = errors.New("raftstore: the log is of a newer round")
	// ErrBroken says that the head names what is not there.
	ErrBroken = errors.New("raftstore: a part of the log is missing")
	// ErrTooLarge says that an entry does not fit into an object.
	ErrTooLarge = errors.New("raftstore: the entry is too large")
)

// Objects is what the store needs of the cluster.
type Objects interface {
	Get(ctx context.Context, name string) (kube.Object, error)
	Create(ctx context.Context, o kube.Object) (kube.Object, error)
	Update(ctx context.Context, o kube.Object) (kube.Object, error)
	Delete(ctx context.Context, name string) error
	Remove(ctx context.Context, name, version string) error
	List(ctx context.Context, kind string) ([]kube.Object, error)
}

const (
	headName   = "gleipnir-log"
	closedName = headName + "-closed-"
	partName   = headName + "-part-"

	kindHead   = "head"
	kindClosed = "closed"
	kindPart   = "part"

	// partBytes is how much one object holds. The API server takes 1 MiB.
	partBytes = 512 << 10
	mostBytes = 1000 << 10
	// atOnce is how many objects are read or deleted at a time.
	atOnce = 16

	// Patience is how long a write is tried again before this process gives up its turn.
	Patience = 10 * time.Second
	oneTry   = 3 * time.Second
	pause    = 100 * time.Millisecond

	keepClosed = 24 * time.Hour
	sweepAfter = 10 * time.Minute
	snapshots  = 2
)

// part names an object: the turn in which it was written, and its number in that turn.
type part struct {
	Turn, Number uint64
}

func (p part) name() string { return fmt.Sprintf("%s%d-%d", partName, p.Turn, p.Number) }

func readPart(name string) (p part, ok bool) {
	turn, number, ok := strings.Cut(strings.TrimPrefix(name, partName), "-")
	var errTurn, errNumber error
	p.Turn, errTurn = strconv.ParseUint(turn, 10, 64)
	p.Number, errNumber = strconv.ParseUint(number, 10, 64)
	return p, ok && errTurn == nil && errNumber == nil
}

// span is the range of positions in an object that counts. It is written as four numbers, since a head may hold a thousand of them.
type span struct {
	part
	First, Last uint64
}

func (s span) MarshalJSON() ([]byte, error) {
	return json.Marshal([4]uint64{s.Turn, s.Number, s.First, s.Last})
}

func (s *span) UnmarshalJSON(b []byte) error {
	var n [4]uint64
	err := json.Unmarshal(b, &n)
	*s = span{part{n[0], n[1]}, n[2], n[3]}
	return err
}

type snapshot struct {
	Meta  raft.SnapshotMeta `json:"meta"`
	Parts []part            `json:"parts"`
}

type head struct {
	Round uint64 `json:"round"`
	Turn  uint64 `json:"turn"`
	// Speaker is a word that only the process of this turn has.
	Speaker string `json:"speaker"`
	// Count rises with every write.
	Count     uint64            `json:"count"`
	Values    map[string][]byte `json:"values"`
	Entries   []span            `json:"entries"`
	Snapshots []snapshot        `json:"snapshots"`
	// Carried is what Reset took over from the round before.
	Carried []byte `json:"carried,omitempty"`
	// ClosedAt is set in the copy of the head of a round that is over.
	ClosedAt *time.Time `json:"closed_at,omitempty"`
}

// clone gives a copy whose lists can be changed.
func (h head) clone() head {
	h.Values, h.Entries, h.Snapshots = maps.Clone(h.Values), slices.Clone(h.Entries), slices.Clone(h.Snapshots)
	if h.Values == nil {
		h.Values = map[string][]byte{}
	}
	return h
}

func (h head) named(into map[part]bool) {
	for _, s := range h.Entries {
		into[s.part] = true
	}
	for _, s := range h.Snapshots {
		for _, p := range s.Parts {
			into[p] = true
		}
	}
}

// Store is a raft.LogStore, a raft.StableStore and a raft.SnapshotStore.
type Store struct {
	objects  Objects
	clock    clock.Clock
	patience time.Duration
	ctx      context.Context
	stop     context.CancelFunc

	// write is held through a whole change, and mu only while the fields below it are read or set.
	write   sync.Mutex
	mu      sync.RWMutex
	head    head
	version string
	log     []raft.Log
	number  uint64
	loose   map[part]bool
	lost    chan struct{}
}

var (
	_ raft.LogStore          = (*Store)(nil)
	_ raft.MonotonicLogStore = (*Store)(nil)
	_ raft.StableStore       = (*Store)(nil)
	_ raft.SnapshotStore     = (*Store)(nil)
)

// Open begins to speak: from here on whoever spoke before can write nothing. A log that is not there yet begins with this round. One of an
// older round is opened as it is, and Reset goes on to the new one. patience is Patience, except in tests.
func Open(caller context.Context, objects Objects, c clock.Clock, round uint64, patience time.Duration) (*Store, error) {
	ctx, stop := context.WithCancel(context.WithoutCancel(caller))
	s := &Store{objects: objects, clock: c, patience: patience, ctx: ctx, stop: stop, lost: make(chan struct{}), loose: map[part]bool{}}
	stays := context.AfterFunc(caller, stop)
	err := s.open(round)
	if !stays() && err == nil {
		// The caller gave up at the last moment, and the store is stopped already.
		err = caller.Err()
	}
	if err != nil {
		stop()
		return nil, err
	}
	return s, nil
}

func (s *Store) open(round uint64) error {
	speaker := ids.New("spk")
	turn := uint64(0)
	for {
		was, version, err := s.readHead()
		if errors.Is(err, kube.ErrNotFound) {
			was, version = head{Round: round}, ""
			was.Turn, err = s.lastTurn()
		}
		switch {
		case err != nil:
			return err
		case was.Round > round:
			return ErrRound
		case turn > 0 && was.Turn >= turn && was.Speaker != speaker:
			return ErrLost
		}
		if was.Speaker != speaker {
			next := was.clone()
			next.Turn, next.Speaker, next.Count = was.Turn+1, speaker, was.Count+1
			turn = next.Turn
			if version, err = s.putHead(next, version); errors.Is(err, ErrLost) {
				// Either the one who spoke before wrote once more, or another one began too.
				continue
			} else if err != nil {
				return err
			}
			was = next
		}
		s.head, s.version = was, version
		s.log, err = s.readEntries(was.Entries)
		return err
	}
}

// Close ends every call that runs. It gives up nothing: another process may speak at any time.
func (s *Store) Close() { s.stop() }

// Lost is closed when this process has no right to speak any more. It must end then.
func (s *Store) Lost() <-chan struct{} { return s.lost }

// Round is the one that the log belongs to.
func (s *Store) Round() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.head.Round
}

// Carried is what the last Reset was given.
func (s *Store) Carried() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.head.Carried
}

// lastTurn is for a log without a head. Somebody may have deleted the head alone, and no name of an object may come twice.
func (s *Store) lastTurn() (last uint64, err error) {
	var parts []kube.Object
	err = s.again(func(ctx context.Context) (err error) {
		parts, err = s.objects.List(ctx, kindPart)
		return err
	})
	for _, o := range parts {
		if p, ok := readPart(o.Name); ok {
			last = max(last, p.Turn)
		}
	}
	return last, err
}

func (s *Store) readHead() (h head, version string, err error) {
	o, err := s.get(headName)
	if err != nil {
		return h, "", err
	}
	return h, o.Version, json.Unmarshal(o.Data, &h)
}

// again calls do until it has an answer, or patience is over.
func (s *Store) again(do func(ctx context.Context) error) error {
	end := time.Now().Add(s.patience)
	for {
		ctx, cancel := context.WithTimeout(s.ctx, oneTry)
		err := do(ctx)
		cancel()
		if err == nil || !errors.Is(err, kube.ErrDoubt) || time.Now().After(end) {
			return err
		}
		select {
		case <-time.After(pause):
		case <-s.ctx.Done():
			return err
		}
	}
}

func (s *Store) get(name string) (o kube.Object, err error) {
	err = s.again(func(ctx context.Context) (err error) {
		o, err = s.objects.Get(ctx, name)
		return err
	})
	return o, err
}

// putHead writes h over the version, or as the first one. A write without an answer is sent again with the same version, so that at most one
// of them has an effect. ErrLost says that another head stands there, and any other error that nobody knows.
func (s *Store) putHead(h head, version string) (now string, err error) {
	b, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	o := kube.Object{Name: headName, Kind: kindHead, Version: version, Data: b}
	err = s.again(func(ctx context.Context) error {
		var is kube.Object
		var err error
		if version == "" {
			is, err = s.objects.Create(ctx, o)
		} else {
			is, err = s.objects.Update(ctx, o)
		}
		if err == nil {
			now = is.Version
			return nil
		}
		if !errors.Is(err, kube.ErrChanged) && !errors.Is(err, kube.ErrExists) && !errors.Is(err, kube.ErrNotFound) {
			return err
		}
		if version == "" && errors.Is(err, kube.ErrNotFound) {
			return fmt.Errorf("%w: the namespace is not there", kube.ErrRefused)
		}
		// It may be the write of an earlier try.
		if is, err = s.objects.Get(ctx, headName); errors.Is(err, kube.ErrNotFound) {
			return ErrLost
		} else if err != nil {
			return err
		}
		var stands head
		if err := json.Unmarshal(is.Data, &stands); err != nil {
			return err
		}
		if stands.Speaker != h.Speaker || stands.Count != h.Count {
			return ErrLost
		}
		now = is.Version
		return nil
	})
	return now, err
}

// change writes the head that do makes of the present one, with the log that belongs to it. The caller holds s.write.
func (s *Store) change(log []raft.Log, do func(h *head)) error {
	if err := s.speaks(); err != nil {
		return err
	}
	was := s.head
	next := was.clone()
	do(&next)
	next.Count++
	version, err := s.putHead(next, s.version)
	if err != nil {
		// Whether the write arrives later nobody knows, so nothing can be built on what is here.
		s.mu.Lock()
		close(s.lost)
		s.mu.Unlock()
		return fmt.Errorf("%w: %w", ErrLost, err)
	}
	s.mu.Lock()
	s.head, s.version, s.log = next, version, log
	s.mu.Unlock()
	s.release(was, next)
	return nil
}

func (s *Store) speaks() error {
	select {
	case <-s.lost:
		return ErrLost
	case <-s.ctx.Done():
		return ErrLost
	default:
		return nil
	}
}

// release deletes the objects that the head does not name any more. What does not go now goes with the next one or with a sweep. A round that
// is over keeps its objects.
func (s *Store) release(was, next head) {
	if was.Round == next.Round {
		before, now := map[part]bool{}, map[part]bool{}
		was.named(before)
		next.named(now)
		for p := range before {
			if !now[p] {
				s.loose[p] = true
			}
		}
	}
	named := map[part]bool{}
	next.named(named)
	maps.DeleteFunc(s.loose, func(p part, _ bool) bool { return named[p] })
	// A snapshot lets a thousand of them go, and no entry is written meanwhile.
	for some := range slices.Chunk(slices.Collect(maps.Keys(s.loose)), atOnce) {
		errs := make([]error, len(some))
		var wait sync.WaitGroup
		for i, p := range some {
			wait.Go(func() {
				ctx, cancel := context.WithTimeout(s.ctx, oneTry)
				defer cancel()
				errs[i] = s.objects.Delete(ctx, p.name())
			})
		}
		wait.Wait()
		for i, p := range some {
			if errs[i] == nil {
				delete(s.loose, p)
			}
		}
		if errors.Join(errs...) != nil {
			return
		}
	}
}

// put writes an object of this turn. It counts only when a head names it. The caller holds s.write.
func (s *Store) put(b []byte) (part, error) {
	s.number++
	p := part{s.head.Turn, s.number}
	err := s.again(func(ctx context.Context) error {
		_, err := s.objects.Create(ctx, kube.Object{Name: p.name(), Kind: kindPart, Data: b, Fixed: true})
		if !errors.Is(err, kube.ErrExists) {
			return err
		}
		// It is the write of an earlier try, since only this process writes under this name.
		is, err := s.objects.Get(ctx, p.name())
		if err == nil && !bytes.Equal(is.Data, b) {
			return ErrBroken
		}
		return err
	})
	if err != nil {
		s.loose[p] = true
	}
	return p, err
}

// Reset ends the log of the round and begins an empty one for a newer round, which has carry. The objects of the old one are kept for a day.
// The library must be shut down before, or it would go on with the old positions in the new log.
func (s *Store) Reset(round uint64, carry []byte) error {
	s.write.Lock()
	defer s.write.Unlock()
	if err := s.speaks(); err != nil {
		return err
	}
	if round <= s.head.Round {
		return ErrRound
	}
	now := s.clock.Now()
	closed := s.head.clone()
	closed.ClosedAt = &now
	b, err := json.Marshal(closed)
	if err != nil {
		return err
	}
	o := kube.Object{Name: closedName + strconv.FormatUint(closed.Round, 10), Kind: kindClosed, Data: b}
	if err := s.again(func(ctx context.Context) error {
		_, err := s.objects.Create(ctx, o)
		if !errors.Is(err, kube.ErrExists) {
			return err
		}
		// An earlier Reset did not come to its end.
		is, err := s.objects.Get(ctx, o.Name)
		if err != nil {
			return again(err)
		}
		var stands head
		if err := json.Unmarshal(is.Data, &stands); err != nil {
			return err
		}
		if stands.Turn > closed.Turn {
			return ErrLost
		}
		o.Version = is.Version
		_, err = s.objects.Update(ctx, o)
		return again(err)
	}); err != nil {
		return err
	}
	return s.change(nil, func(h *head) {
		h.Round, h.Carried, h.Values, h.Entries, h.Snapshots = round, carry, map[string][]byte{}, nil, nil
	})
}

// again makes an answer that says that somebody else wrote meanwhile into one that is worth another try.
func again(err error) error {
	if errors.Is(err, kube.ErrChanged) || errors.Is(err, kube.ErrNotFound) {
		return kube.ErrDoubt
	}
	return err
}

// Sweep deletes what no head names: objects that a process wrote before it died, and rounds that are over for a day. It touches only what was
// written in an earlier turn than this one, and does nothing when this process speaks no more.
func (s *Store) Sweep(ctx context.Context) error {
	s.mu.RLock()
	turn, speaker, now, named := s.head.Turn, s.head.Speaker, s.clock.Now(), map[part]bool{}
	s.head.named(named)
	s.mu.RUnlock()
	var is head
	// The parts come first: what a round that is closed in between names was named by the head of this turn.
	parts, err := s.objects.List(ctx, kindPart)
	if err != nil {
		return err
	}
	// What is in this list was written before this moment. If this process still speaks now, whoever comes next counts on from its turn. If
	// somebody deleted the head, a new log may count from a lower one.
	if o, err := s.objects.Get(ctx, headName); errors.Is(err, kube.ErrNotFound) {
		return ErrLost
	} else if err != nil {
		return err
	} else if err := json.Unmarshal(o.Data, &is); err != nil {
		return err
	}
	if is.Speaker != speaker {
		return ErrLost
	}
	closed, err := s.objects.List(ctx, kindClosed)
	if err != nil {
		return err
	}
	for _, c := range closed {
		o, err := s.objects.Get(ctx, c.Name)
		if errors.Is(err, kube.ErrNotFound) {
			continue
		} else if err != nil {
			return err
		}
		var h head
		if err := json.Unmarshal(o.Data, &h); err != nil {
			return err
		}
		if h.ClosedAt == nil || now.Sub(*h.ClosedAt) >= keepClosed {
			if err := s.objects.Remove(ctx, o.Name, o.Version); err == nil {
				continue
			} else if !errors.Is(err, kube.ErrChanged) {
				return err
			}
			// It was closed anew just now, by a later turn, and names what this turn named.
		}
		h.named(named)
	}
	for _, o := range parts {
		p, ok := readPart(o.Name)
		if !ok || p.Turn >= turn || named[p] || now.Sub(o.Made) < sweepAfter {
			continue
		}
		if err := s.objects.Delete(ctx, o.Name); err != nil {
			return err
		}
	}
	return nil
}
