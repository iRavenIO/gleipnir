package ledger

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/send"
)

const (
	// atOnce is how many records are kept and noted together.
	atOnce = 100
	// turnFor is how long a copy records alone after its last look.
	turnFor = 30 * time.Second
)

var turn = cache.Key("gleipnir", "recorder")

// Recorder brings what the store knows of ended runs and of their calls to the ledger. One copy does it at a time. When that copy dies
// between the record and the note, the next one records it once more with the same source_id.
type Recorder struct {
	Store  *store.Store
	Ledger Ledger
	Cache  cache.Client
	// Copy names this process.
	Copy string
	// Every is how often it looks, and After how long it waits after a failure.
	Every, After time.Duration
}

// Run records until ctx ends.
func (r *Recorder) Run(ctx context.Context) {
	for ctx.Err() == nil {
		wait := r.Every
		if err := r.Once(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "ledger.waiting", logx.ErrorKind("vor"))
			wait = r.After
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
	}
}

// Once records everything that is due, when it is the turn of this copy.
func (r *Recorder) Once(ctx context.Context) error {
	for {
		mine, err := r.mine(ctx)
		if err != nil || !mine {
			return err
		}
		calls, err := r.Store.CallsToRecord(ctx, atOnce)
		if err != nil {
			return err
		}
		events := make([]send.Event, len(calls))
		for i, c := range calls {
			events[i] = r.Ledger.calls(c)
		}
		if err := r.keep(ctx, events, func() error { return r.Store.CallsRecorded(ctx, calls) }); err != nil {
			return err
		}
		if len(calls) == atOnce {
			continue
		}
		ends, err := r.Store.EndsToRecord(ctx, atOnce)
		if err != nil {
			return err
		}
		events = nil
		runs := make([]string, len(ends))
		for i, f := range ends {
			events, runs[i] = append(events, r.Ledger.started(f), r.Ledger.ended(f)), f.Run
		}
		if err := r.keep(ctx, events, func() error { return r.Store.EndsRecorded(ctx, runs) }); err != nil || len(ends) < atOnce {
			return err
		}
	}
}

// keep notes that events are recorded only when they are on the disk.
func (r *Recorder) keep(ctx context.Context, events []send.Event, note func() error) error {
	if len(events) == 0 {
		return nil
	}
	if r.Ledger.Teller != nil {
		if err := r.Ledger.Teller.Keep(ctx, events...); err != nil {
			return err
		}
	}
	return note()
}

func (r *Recorder) mine(ctx context.Context) (bool, error) {
	mine, err := r.Cache.SetNX(ctx, turn, r.Copy, turnFor)
	if err != nil || mine {
		return mine, err
	}
	who, found, err := r.Cache.Get(ctx, turn)
	if err != nil || !found || who != r.Copy {
		return false, err
	}
	return true, r.Cache.Expire(ctx, turn, turnFor)
}
