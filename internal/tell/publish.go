package tell

import (
	"context"
	"time"

	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

// atOnce is how many events are read and noted together.
const atOnce = 100

// Publisher sends the events that are due. Several copies may do it at once: an event then comes twice, with the same id.
type Publisher struct {
	Store *store.Store
	Queue interface {
		Send(ctx context.Context, m queue.Message) error
	}
	// Every is how often it looks, and After how long it waits when the queue or the store does not answer.
	Every, After time.Duration
}

// Run sends until ctx ends.
func (p *Publisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		wait := p.Every
		if err := p.Once(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "tell.waiting", logx.ErrorKind("queue"))
			wait = p.After
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
	}
}

// Once sends everything that is due. An event is noted only after the queue took it, so it can come twice and is never lost.
func (p *Publisher) Once(ctx context.Context) error {
	if err := p.all(ctx, p.Store.StartsToTell, started, p.Store.StartsTold); err != nil {
		return err
	}
	return p.all(ctx, p.Store.EndsToTell, ended, p.Store.EndsTold)
}

func (p *Publisher) all(ctx context.Context, due func(context.Context, int) ([]store.Fact, error), message func(string, store.Fact) (queue.Message, error),
	note func(context.Context, []string) error) error {
	for {
		facts, err := due(ctx, atOnce)
		if err != nil || len(facts) == 0 {
			return err
		}
		var sent []string
		for _, f := range facts {
			var m queue.Message
			if m, err = message(p.Store.Tenant, f); err != nil {
				break
			}
			if err = p.Queue.Send(ctx, m); err != nil {
				break
			}
			sent = append(sent, f.Run)
		}
		if noted := note(ctx, sent); noted != nil {
			return noted
		}
		if err != nil || len(facts) < atOnce {
			return err
		}
	}
}
