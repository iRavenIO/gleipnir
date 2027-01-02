// Package placement keeps which member has which run, in a log that the clusters share. The log is driven by github.com/hashicorp/raft.
package placement

import (
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/ids"
)

type Kind string

const (
	// Taken: the installation gave a run to the leader.
	Taken Kind = "taken"
	// Placed: a member has the run. The round and the position of this entry are the number of the placement.
	Placed Kind = "placed"
	// Ended and Lost: it is over, at the member or without a word from it. The first of the two stands.
	Ended Kind = "ended"
	Lost  Kind = "lost"
	// Told: the installation has confirmed the end.
	Told Kind = "told"
	// Seen: the last count that an answer to take gave.
	Seen Kind = "seen"
	// Patience: how long a member goes on without a leader has another value. The one before holds beside it until Settled, which says that
	// every member has confirmed the new one.
	Patience Kind = "patience"
	Settled  Kind = "settled"
)

// Run is what the leader must know to place it. Its command and its folder never come here.
type Run struct {
	ID    string   `json:"id"`
	Owner string   `json:"owner"`
	Where []string `json:"where,omitempty"`
	Level string   `json:"level"`
	Size  string   `json:"size,omitempty"`
}

// Entry is one word of the log.
type Entry struct {
	Kind Kind `json:"kind"`
	// Take is for Taken alone, Seen for the kind of its name, and Seconds for Patience and Settled. The others name the run.
	Take    *Run   `json:"take,omitempty"`
	Seen    string `json:"seen,omitempty"`
	Seconds int64  `json:"seconds,omitempty"`
	Run     string `json:"run,omitempty"`
	// Member is for Placed.
	Member string `json:"member,omitempty"`
	// Position is that of the placement which ended or was lost, and 0 for a run that never had one.
	Position uint64 `json:"position,omitempty"`
	// Contact is for Lost: the last moment at which the member can have heard from a leader.
	Contact *time.Time `json:"contact,omitempty"`
}

// MostBytes is how large an entry may be.
const MostBytes = 4 << 10

func (e Entry) valid() bool {
	if of := e.Kind == Patience || e.Kind == Settled; of != (e.Seconds > 0) || e.Seconds < 0 || (e.Kind == Lost) != (e.Contact != nil) {
		return false
	}
	switch e.Kind {
	case Patience, Settled:
		return e.Take == nil && e.Seen+e.Run+e.Member == "" && e.Position == 0
	case Taken:
		return e.Take != nil && ids.Valid(e.Take.ID, "run") && e.Take.Owner != "" && e.Seen+e.Run+e.Member == "" && e.Position == 0
	case Placed:
		return e.Take == nil && ids.Valid(e.Run, "run") && ids.Valid(e.Member, "mem") && e.Seen == "" && e.Position == 0
	case Ended, Lost:
		return e.Take == nil && ids.Valid(e.Run, "run") && e.Seen+e.Member == ""
	case Told:
		return e.Take == nil && ids.Valid(e.Run, "run") && e.Seen+e.Member == "" && e.Position == 0
	case Seen:
		return e.Take == nil && e.Seen != "" && e.Run+e.Member == "" && e.Position == 0
	}
	return false
}

// Applied is an entry that a majority has.
type Applied struct {
	Entry
	// At is the position of the entry.
	At uint64
	// Took says that the entry changed something. A second Placed of a run does not.
	Took bool
}

// Item is a run as the log knows it.
type Item struct {
	Run
	// State is empty while the run waits for a member.
	State  Kind   `json:"state,omitempty"`
	Member string `json:"member,omitempty"`
	// Position is that of the entry that placed it, and 0 if it never was.
	Position uint64 `json:"position,omitempty"`
	// TakenAt is the position of the entry that took it in.
	TakenAt uint64     `json:"taken_at"`
	EndedAt *time.Time `json:"ended_at,omitempty"`
	Told    bool       `json:"told,omitempty"`
	// Contact is that of the entry which said that the run is lost.
	Contact *time.Time `json:"contact,omitempty"`
}

// keepEnded is how long after its end a run is known at least, and longer until the end was told. The leader names those that ended in the last
// day to a database that was put back.
const keepEnded = 25 * time.Hour

type state struct {
	// Since is the time of the first entry, and Seen the last count.
	Since time.Time       `json:"since"`
	Seen  string          `json:"seen"`
	Items map[string]Item `json:"items"`
	// Patience is the newest value in seconds, and Before the largest of those before it that a member may still go by.
	Patience int64 `json:"patience,omitempty"`
	Before   int64 `json:"before,omitempty"`
}

// machine is the state that the log leads to. What it does follows from the entries alone, so it is the same for everybody who reads them.
type machine struct {
	mu sync.RWMutex
	state
	// wake has room for one word: there is something in queue.
	queue []Applied
	wake  chan struct{}
}

func newMachine() *machine {
	return &machine{state: state{Items: map[string]Item{}}, wake: make(chan struct{}, 1)}
}

// Apply answers with an Applied.
func (m *machine) Apply(l *raft.Log) any {
	var a Applied
	m.mu.Lock()
	defer m.mu.Unlock()
	a.At = l.Index
	// An entry that this version does not know changes nothing.
	if err := json.Unmarshal(l.Data, &a.Entry); err == nil && a.valid() {
		a.Took = m.take(a.Entry, l.Index, l.AppendedAt.UTC())
	}
	m.queue = append(m.queue, a)
	select {
	case m.wake <- struct{}{}:
	default:
	}
	return a
}

func (m *machine) take(e Entry, position uint64, at time.Time) bool {
	if m.Since.IsZero() {
		m.Since = at
	}
	maps.DeleteFunc(m.Items, func(_ string, i Item) bool { return i.Told && at.Sub(*i.EndedAt) > keepEnded })
	if e.Kind == Seen {
		took := m.state.Seen != e.Seen
		m.state.Seen = e.Seen
		return took
	}
	switch e.Kind {
	case Patience:
		took := m.Patience != e.Seconds
		if took {
			m.Patience, m.Before = e.Seconds, max(m.Before, m.Patience)
		}
		return took
	case Settled:
		took := m.Before != 0 && m.Patience == e.Seconds
		if took {
			m.Before = 0
		}
		return took
	}
	if e.Kind == Taken {
		if _, there := m.Items[e.Take.ID]; there {
			return false
		}
		m.Items[e.Take.ID] = Item{Run: *e.Take, TakenAt: position}
		return true
	}
	i, there := m.Items[e.Run]
	if !there {
		return false
	}
	switch over := i.State == Ended || i.State == Lost; {
	case e.Kind == Placed && i.State == "":
		i.State, i.Member, i.Position = Placed, e.Member, position
	case (e.Kind == Ended || e.Kind == Lost) && !over && i.Position == e.Position:
		i.State, i.EndedAt, i.Contact = e.Kind, &at, e.Contact
	case e.Kind == Told && over && !i.Told:
		i.Told = true
	default:
		return false
	}
	m.Items[e.Run] = i
	return true
}

// all gives the runs in the order in which they were taken in.
func (m *machine) all() []Item {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.SortedFunc(maps.Values(m.Items), func(a, b Item) int { return cmp.Compare(a.TakenAt, b.TakenAt) })
}

func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, err := json.Marshal(m.state)
	return snapshot(b), err
}

func (m *machine) Restore(r io.ReadCloser) error {
	defer func() { _ = r.Close() }()
	s := state{Items: map[string]Item{}}
	if err := json.NewDecoder(r).Decode(&s); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	return nil
}

type snapshot []byte

func (s snapshot) Persist(k raft.SnapshotSink) error {
	if _, err := k.Write(s); err != nil {
		_ = k.Cancel()
		return err
	}
	return k.Close()
}

func (snapshot) Release() {}

// number names a placement of this round.
func number(round, position uint64) domain.PlaceNumber {
	return domain.PlaceNumber{Round: int64(round), Position: int64(position)}
}
