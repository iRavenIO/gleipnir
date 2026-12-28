package follow

import (
	"sync"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

const (
	// keep is how many bytes of a run's output are kept in all, in at most pieces events of at most piece bytes.
	keep   = 1 << 20
	piece  = 32 << 10
	pieces = 20000
	// One write holds so much that a run with all its output waiting ends soon, and little enough for the time a write
	// may take.
	writeBytes  = 128 << 10
	writeEvents = 500
)

// output holds what a command wrote until it is in the store. A write never waits for the store.
type output struct {
	mu            sync.Mutex
	waiting       []domain.Event
	made          int
	kept, leftOut int64
	now           func() int64
}

func (o *output) write(stream string, b []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	take := min(int64(len(b)), keep-o.kept)
	o.leftOut += int64(len(b)) - take
	for b = b[:take]; len(b) > 0; {
		if n := len(o.waiting); n > 0 && o.waiting[n-1].Stream == stream && len(o.waiting[n-1].Data) < piece {
			last := &o.waiting[n-1]
			more := min(len(b), piece-len(last.Data))
			last.Data = append(last.Data, b[:more]...)
			o.kept += int64(more)
			b = b[more:]
			continue
		}
		if o.made == pieces {
			o.leftOut += int64(len(b))
			o.kept = keep // what comes now is behind the cut
			return
		}
		o.made++
		o.waiting = append(o.waiting, domain.Event{Type: domain.EventOutput, At: o.now(), Stream: stream})
	}
}

// oneWrite is the part of the events that goes into the next write.
func oneWrite(events []domain.Event) []domain.Event {
	size := 0
	for i, e := range events {
		if size += len(e.Data); i == writeEvents || i > 0 && size > writeBytes {
			return events[:i]
		}
	}
	return events
}

// take gives what waits and forgets it.
func (o *output) take() []domain.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := o.waiting
	o.waiting = nil
	return out
}

// gap is the event that says how much was left out, if anything was.
func (o *output) gap() []domain.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.leftOut == 0 {
		return nil
	}
	return []domain.Event{{Type: domain.EventGap, At: o.now(), Bytes: o.leftOut}}
}
