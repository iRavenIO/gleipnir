package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/domain"
)

// mostNames is how many hosts and rules are told apart in one minute. A program can call hosts without end.
const mostNames = 200

var (
	errElsewhere = errors.New("another process told of calls of this run")
	errRunOver   = errors.New("the installation wants no more of this run")
)

// counting adds up the calls of one run.
type counting struct {
	mu sync.Mutex
	// told is the record of the base up to which the installation knows all calls, and read the last one that was read.
	told, read int64
	minute     int64
	sums       []domain.Calls
	// seal is the hash of the last seal under the log.
	seal string
}

// Calls follows the log of a run and tells the installation which calls left it. It is done when the log is at its end and all is told.
// A log that the base cannot give is not waited for without end: the installation then has no seal of it.
func (f *Files) Calls(a Assignment, uid, id string) (done bool) {
	done, _ = f.do(a.Spec.Run, "calls", resultWithin, false, func(ctx context.Context, c *carried) error {
		if err := f.count(ctx, c, a, uid, id); !errors.Is(err, errRunOver) {
			return err
		}
		return nil
	})
	return done
}

func (f *Files) count(ctx context.Context, c *carried, a Assignment, uid, id string) error {
	had, err := f.API.calls(ctx, a.Spec.Run, a.Spec.Number, toldCalls{})
	if err != nil || had.Over {
		return err
	}
	n := &counting{told: had.Read, read: had.Read}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	go func() {
		tick := time.NewTicker(min(12*f.Pause, time.Minute))
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			var err error
			n.mu.Lock()
			if len(n.sums) > 0 && n.minute < time.Now().Unix()/60 {
				err = f.tellCalls(ctx, a, n, false)
			}
			n.mu.Unlock()
			if err != nil {
				stop(err)
				return
			}
		}
	}()
	for {
		// The stream lasts as long as the run, so the way to the run is opened with a call that is short.
		var base Base
		err := f.open(ctx, c, a, uid, func(b Base) error { base = b; _, err := b.Get(ctx, id); return err })
		if err == nil {
			err = base.Events(ctx, id, n.read, func(e client.Event) error { return f.counted(ctx, a, n, e) })
		}
		switch {
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case err == nil:
			n.mu.Lock()
			defer n.mu.Unlock()
			return f.tellCalls(ctx, a, n, true)
		case errors.Is(err, errElsewhere) || errors.Is(err, errRunOver):
			return err
		case f.ended(c):
			return fromBase{err}
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(min(f.Pause, attachLate)):
		}
	}
}

func (f *Files) counted(ctx context.Context, a Assignment, n *counting, e client.Event) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch e.Kind {
	case "seal":
		sum := sha256.Sum256(e.Data)
		n.seal = hex.EncodeToString(sum[:])
	case "record":
		if call, found := callOf(e.Data); found {
			// A call can be written down after a later one. It then counts in the minute of that one.
			call.Minute = max(call.Minute, n.minute)
			if call.Minute > n.minute && len(n.sums) > 0 {
				if err := f.tellCalls(ctx, a, n, false); err != nil {
					return err
				}
			}
			n.add(call)
		}
		n.read = e.Seq
	}
	return nil
}

func (n *counting) add(call domain.Calls) {
	n.minute = call.Minute
	for range 2 {
		for i := range n.sums {
			if s := &n.sums[i]; s.Host == call.Host && s.Refused == call.Refused && s.Rule == call.Rule {
				s.Count, s.Failed, s.Up, s.Down = s.Count+1, s.Failed+call.Failed, s.Up+call.Up, s.Down+call.Down
				return
			}
		}
		if len(n.sums) < mostNames {
			break
		}
		call.Host, call.Rule = "", ""
	}
	n.sums = append(n.sums, call)
}

// tellCalls does not come back before the installation took the sums. The log waits meanwhile in the base. n is locked.
func (f *Files) tellCalls(ctx context.Context, a Assignment, n *counting, last bool) error {
	t := toldCalls{After: n.told, Read: n.read, Calls: n.sums}
	if last {
		t.Seal = n.seal
	}
	for {
		kept, err := f.API.calls(ctx, a.Spec.Run, a.Spec.Number, t)
		switch {
		case err == nil && kept.Over:
			return errRunOver
		case err == nil && kept.Read != n.read:
			return errElsewhere
		case err == nil:
			n.told, n.sums = n.read, nil
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.Pause):
		}
	}
}

// callOf reads a call that the gateway of a run let out or refused. What a program says of itself is none.
func callOf(text []byte) (c domain.Calls, found bool) {
	var said struct {
		Kind    string `json:"kind"`
		Trust   string `json:"trust"`
		Outcome string `json:"outcome"`
		Ts      int64  `json:"ts"`
		EndTs   int64  `json:"end_ts"`
		Attrs   struct {
			Host       string `json:"host"`
			Rule       string `json:"ruleId"`
			Alert      string `json:"alert"`
			Connection any    `json:"connectionId"`
			Exchange   any    `json:"exchangeId"`
			Up         int64  `json:"bytesUp"`
			Down       int64  `json:"bytesDown"`
		} `json:"attrs"`
	}
	if json.Unmarshal(text, &said) != nil || said.Trust != "host" {
		return c, false
	}
	c = domain.Calls{Minute: min(max(said.Ts, said.EndTs)/time.Minute.Microseconds(), time.Now().Unix()/60), Count: 1}
	switch blocked := said.Outcome == "blocked"; {
	case said.Kind == "net":
		c.Host, c.Rule = domain.CallName(said.Attrs.Host, domain.MostHost), domain.CallName(said.Attrs.Rule, domain.MostRule)
		c.Up, c.Down = said.Attrs.Up, said.Attrs.Down
		if said.Outcome != "ok" {
			c.Failed = 1
		}
	case said.Kind == "blocked", said.Kind == "dns" && blocked:
		c.Refused, c.Rule = true, domain.CallName(said.Attrs.Rule, domain.MostRule)
	case said.Kind == "alert" && said.Attrs.Connection == nil && said.Attrs.Exchange == nil:
		// An alert with a connection or an exchange has the record of that beside it.
		c.Refused, c.Rule = true, domain.CallName(said.Attrs.Alert, domain.MostRule)
	default:
		return c, false
	}
	return c, true
}
