// Package output holds what the command of a run writes until it is kept, and cuts it into events.
package output

import (
	"sync"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

const (
	// Keep is how many bytes of a run's output are kept in all.
	Keep = 64 << 20
	// The First bytes are kept for good, in events of at most Piece bytes, and are there at once. What is behind First bytes or
	// Pieces events comes in blocks, is there after BlockWait at the latest, and goes with the files of the run.
	First     = 1 << 20
	Piece     = 32 << 10
	Pieces    = 100_000
	Block     = 1 << 20
	BlockWait = 5 * time.Second
	// One object holds at most so much.
	ObjectBytes  = 1 << 20
	ObjectEvents = 5000
)

// The streams of a command.
const (
	Out = "stdout"
	Err = "stderr"
)

// of is the place of a stream in a pair.
func of(stream string) int {
	if stream == Err {
		return 1
	}
	return 0
}

// Spread is the time between two objects of a run that made n of them, so that a long run does not make very many.
func Spread(n int) time.Duration {
	switch {
	case n < 100:
		return 200 * time.Millisecond
	case n < 1000:
		return time.Second
	}
	return 5 * time.Second
}

// Upto adds an event to how many bytes of each stream were there before it.
func Upto(was [2]int64, e domain.Event) [2]int64 {
	was[of(e.Stream)] += int64(len(e.Data)) + e.Bytes
	return was
}

// Buffer holds what a command wrote until it is in the object store. A write never waits for that, so this is at most Keep
// bytes.
type Buffer struct {
	mu      sync.Mutex
	waiting []domain.Event
	made    int
	kept    int64
	leftOut [2]int64
	// blocks says that the output comes in blocks from now on. The order between the two streams is then kept
	// from block to block only.
	blocks bool
	// Now gives the time of an event in milliseconds.
	Now func() int64
}

// Write takes what the command wrote to a stream. It does not keep b.
func (o *Buffer) Write(stream string, b []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	take := min(int64(len(b)), Keep-o.kept)
	o.leftOut[of(stream)] += int64(len(b)) - take
	for b = b[:take]; len(b) > 0; {
		o.blocks = o.blocks || o.kept >= First || o.made >= Pieces
		e, room := o.open(stream)
		n := min(len(b), room)
		e.Data = append(e.Data, b[:n]...)
		o.kept += int64(n)
		b = b[n:]
	}
}

// open gives the event that takes the next bytes of a stream, and how many it takes.
func (o *Buffer) open(stream string) (*domain.Event, int) {
	most := Piece
	if o.blocks {
		most = Block
	}
	for i := len(o.waiting) - 1; i >= 0; i-- {
		e := &o.waiting[i]
		if e.Block != o.blocks || e.Type != domain.EventOutput {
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
	o.waiting = append(o.waiting, domain.Event{Type: domain.EventOutput, At: o.Now(), Stream: stream, Block: o.blocks})
	return &o.waiting[len(o.waiting)-1], o.room(most)
}

// room ends an event where the blocks begin.
func (o *Buffer) room(n int) int {
	if o.blocks {
		return n
	}
	return min(n, int(First-o.kept))
}

// OneObject is the part of the events that goes into the next object.
func OneObject(events []domain.Event) []domain.Event {
	size := 0
	for i, e := range events {
		size += len(e.Data)
		if i == ObjectEvents || i > 0 && size > ObjectBytes {
			return events[:i]
		}
	}
	return events
}

// Take gives what waits and forgets it. A block that is not full waits a while longer, unless this is the last call.
func (o *Buffer) Take(last bool) []domain.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.waiting); !last && n > 0 && o.waiting[0].Block && o.Now()-o.waiting[0].At < BlockWait.Milliseconds() {
		size := 0
		for _, e := range o.waiting {
			size += len(e.Data)
		}
		if size < Block {
			return nil
		}
	}
	out := o.waiting
	o.waiting = nil
	return out
}

// Left is how many bytes were left out because the run has too much output.
func (o *Buffer) Left() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.leftOut[0] + o.leftOut[1]
}

// Resume goes on behind events that are kept already, and the bytes of each stream that they stand for.
func (o *Buffer) Resume(events int64, upto [2]int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.made, o.kept = int(events), min(upto[0]+upto[1], Keep)
}

// Gap stands in for bytes of a stream that nobody has any more.
func (o *Buffer) Gap(stream string, bytes int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.kept == Keep {
		o.leftOut[of(stream)] += bytes
		return
	}
	o.gap(stream, bytes)
}

func (o *Buffer) gap(stream string, bytes int64) {
	o.made++
	o.waiting = append(o.waiting, domain.Event{Type: domain.EventGap, At: o.Now(), Stream: stream, Bytes: bytes})
}

// Close puts gaps behind the output for what was left out.
func (o *Buffer) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, stream := range []string{Out, Err} {
		if n := o.leftOut[i]; n > 0 {
			o.gap(stream, n)
			o.leftOut[i] = 0
		}
	}
}

// Size is how many bytes wait.
func (o *Buffer) Size() (n int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, e := range o.waiting {
		n += int64(len(e.Data))
	}
	return n
}

// Empty tells whether nothing waits.
func (o *Buffer) Empty() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.waiting) == 0
}
