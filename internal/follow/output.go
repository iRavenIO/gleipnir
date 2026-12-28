package follow

import (
	"sync"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

const (
	// keep is how many bytes of a run's output are kept in all.
	keep = 64 << 20
	// The first bytes are kept for good, in events of at most piece bytes, and are there at once. What is behind first bytes or
	// pieces events comes in blocks, is there after blockWait at the latest, and goes with the files of the run.
	first     = 1 << 20
	piece     = 32 << 10
	pieces    = 100_000
	block     = 1 << 20
	blockWait = 5 * time.Second
	// One object holds at most so much.
	objectBytes  = 1 << 20
	objectEvents = 5000
)

// output holds what a command wrote until it is in the object store. A write never waits for that, so this is at most keep
// bytes.
type output struct {
	mu            sync.Mutex
	waiting       []domain.Event
	made          int
	kept, leftOut int64
	// blocks says that the output comes in blocks from now on. The order between the two streams is then kept
	// from block to block only.
	blocks bool
	now    func() int64
}

func (o *output) write(stream string, b []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	take := min(int64(len(b)), keep-o.kept)
	o.leftOut += int64(len(b)) - take
	for b = b[:take]; len(b) > 0; {
		o.blocks = o.blocks || o.kept >= first || o.made >= pieces
		e, room := o.open(stream)
		n := min(len(b), room)
		e.Data = append(e.Data, b[:n]...)
		o.kept += int64(n)
		b = b[n:]
	}
}

// open gives the event that takes the next bytes of a stream, and how many it takes.
func (o *output) open(stream string) (*domain.Event, int) {
	most := piece
	if o.blocks {
		most = block
	}
	for i := len(o.waiting) - 1; i >= 0; i-- {
		e := &o.waiting[i]
		if e.Block != o.blocks {
			break
		}
		if e.Stream == stream {
			if len(e.Data) < most {
				return e, o.room(most - len(e.Data))
			}
			break
		}
		if !o.blocks {
			break
		}
	}
	o.made++
	o.waiting = append(o.waiting, domain.Event{Type: domain.EventOutput, At: o.now(), Stream: stream, Block: o.blocks})
	return &o.waiting[len(o.waiting)-1], o.room(most)
}

// room ends an event where the blocks begin.
func (o *output) room(n int) int {
	if o.blocks {
		return n
	}
	return min(n, int(first-o.kept))
}

// oneObject is the part of the events that goes into the next object.
func oneObject(events []domain.Event) []domain.Event {
	size := 0
	for i, e := range events {
		size += len(e.Data)
		if i == objectEvents || i > 0 && size > objectBytes {
			return events[:i]
		}
	}
	return events
}

// take gives what waits and forgets it. A block that is not full waits a while longer, unless this is the last call.
func (o *output) take(last bool) []domain.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.waiting); !last && n > 0 && o.waiting[0].Block && o.now()-o.waiting[0].At < blockWait.Milliseconds() {
		size := 0
		for _, e := range o.waiting {
			size += len(e.Data)
		}
		if size < block {
			return nil
		}
	}
	out := o.waiting
	o.waiting = nil
	return out
}

// left is how many bytes were left out because the run has too much output.
func (o *output) left() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.leftOut
}
