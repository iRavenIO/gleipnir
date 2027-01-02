// Package ledger tells Vör, the ledger of the installation, of runs: which calls left them, how they ended, and who allowed a lower level.
// It sends ids, names and numbers, and never what a call or a program said.
package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/tell"
)

// The acts that Gleipnir tells of.
const (
	RunStarted   = "run.started"
	RunEnded     = "run.ended"
	Call         = "call"
	CallRefused  = "call.refused"
	LevelLowered = "level.lowered"
)

// Teller is what the package needs of Vör.
type Teller interface {
	Around(ctx context.Context, e send.Event, do func(end *send.Event) error) error
	// Keep writes events to the disk of this copy, all or none. Without an error they come to Vör, or the installation has none.
	Keep(ctx context.Context, events ...send.Event) error
}

// Ledger builds the events. Without a Teller it tells nobody.
type Ledger struct {
	Teller Teller
	// Installation is the id of the tenant: it vouches for whoever an event names.
	Installation string
}

// Vor is the Teller of a running service.
type Vor struct {
	*tell.Teller
	Install interface {
		State(ctx context.Context) (install.State, error)
	}
	// Most is how many records may wait for Vör.
	Most func() int64
}

var (
	errClosed = errors.New("the folder of the ledger is not open yet")
	errFull   = errors.New("too many records wait for the ledger")
	errNone   = errors.New("there is no record of the installation")
)

// Keep is part of Teller. Nothing is lost when it fails: the rows of the store wait.
func (v Vor) Keep(ctx context.Context, events ...send.Event) error {
	state, err := v.Install.State(ctx)
	if err != nil {
		return err
	}
	if state.Version == "" {
		return errNone
	}
	// A record without a list of products is of an installation that is older than Vör.
	if len(state.Products) == 0 || !state.On("vor") {
		return nil
	}
	sender := v.Sender()
	if sender == nil {
		return errClosed
	}
	waiting, err := sender.Waiting()
	if err != nil {
		return err
	}
	if waiting >= v.Most() {
		return errFull
	}
	return sender.Append(events...)
}

// Lowered makes a run. When it gets a lower level than it asked for, that is recorded before and after, and a run that cannot be recorded
// is not made. The run that make gives can be an older one with the same origin.
func (l Ledger) Lowered(ctx context.Context, r domain.Run, make func() (domain.Run, error)) (made domain.Run, err error) {
	if r.LoweredBy == "" || l.Teller == nil {
		return make()
	}
	e := send.Event{Action: LevelLowered, Actor: l.by(ctx), Targets: target(r.ID),
		Attrs: record.ObjectValue(text("owner", r.Owner), text("asked", r.Asked), text("level", r.Level), text("allowed_by", r.LoweredBy), text("place", r.Place))}
	err = l.Teller.Around(ctx, e, func(end *send.Event) error {
		made, err = make()
		// Only an error that refuses the act is its end. After another one nobody knows whether the store has written.
		if err != nil && (!errors.As(err, new(*errs.Error)) || errs.Is(err, "store_unavailable")) {
			return tell.Unsure(err)
		}
		if err == nil {
			end.Targets = target(made.ID)
		}
		return err
	})
	return made, err
}

// calls builds the record of calls of one minute. A member of the cluster counted them, and Gleipnir takes its word.
func (l Ledger) calls(c store.CallsOf) send.Event {
	action, attrs := Call, []record.Member{text("member", c.Member), whole("minute", c.Minute*60_000), whole("calls", c.Count)}
	if c.Refused {
		action = CallRefused
	} else {
		attrs = append(attrs, whole("failed", c.Failed), whole("bytes_up", c.Up), whole("bytes_down", c.Down))
	}
	if c.Host != "" {
		attrs = append(attrs, text("host", c.Host))
	}
	if c.Rule != "" {
		attrs = append(attrs, text("rule", c.Rule))
	}
	return send.Event{Action: action, SourceID: "calls." + c.Run + "." + strconv.FormatInt(c.Read, 10) + "." + strconv.FormatInt(c.Number, 10),
		Actor: l.system(), Targets: target(c.Run), Attrs: record.ObjectValue(attrs...)}
}

// started builds the record of a start. The ledger looks for one beside each end, and only Gleipnir knows the id of its run.
func (l Ledger) started(f store.Fact) send.Event {
	kind, id, at := "person", f.Owner, f.EndedAt
	switch {
	case f.Parent != "":
		kind, id = "run", f.Parent
	case f.Origin != nil && f.Origin.Schedule != "":
		kind, id = "schedule", f.Origin.ID
	case f.Origin != nil:
		kind, id = "run", f.Origin.ID
	}
	if f.StartedAt != nil {
		at = f.StartedAt
	}
	return send.Event{Action: RunStarted, SourceID: "started." + f.Run, Ts: time.UnixMilli(*at), Actor: l.system(), Targets: target(f.Run),
		Attrs: record.ObjectValue(text("run", f.Run), whole("part", 1), record.Field("origin", record.ObjectValue(text("kind", kind), text("id", id))),
			text("for", f.Owner), text("level", f.Level))}
}

// ended builds the record of an end. The cause is a sentence, which can name an image, so only its hash is in it.
func (l Ledger) ended(f store.Fact) send.Event {
	// The form of the ledger counts in 32 bits.
	most := int64(math.MaxUint32)
	attrs := []record.Member{text("run", f.Run), whole("part", 1), text("end", string(f.State)),
		record.Field("acts", record.ObjectValue(whole("sent", min(f.Calls, most)), whole("refused", min(f.CallsRefused, most)))),
		text("owner", f.Owner), text("level", f.Level), text("place", f.Place), whole("ended_at", *f.EndedAt)}
	if f.Parent != "" {
		attrs = append(attrs, text("parent", f.Parent))
	}
	if f.Origin != nil {
		attrs = append(attrs, text("origin_product", f.Origin.Product), text("origin", f.Origin.ID))
	}
	if f.StartedAt != nil {
		attrs = append(attrs, whole("started_at", *f.StartedAt))
	}
	if f.ExitStatus != nil {
		attrs = append(attrs, whole("exit_status", *f.ExitStatus))
	}
	if f.Cause != nil {
		sum := sha256.Sum256([]byte(*f.Cause))
		attrs = append(attrs, text("cause_sha256", hex.EncodeToString(sum[:])))
	}
	if f.Seal != "" {
		attrs = append(attrs, text("log_seal_sha256", f.Seal))
	}
	return send.Event{Action: RunEnded, SourceID: "ended." + f.Run, Ts: time.UnixMilli(*f.EndedAt), Actor: l.system(), Targets: target(f.Run),
		Attrs: record.ObjectValue(attrs...)}
}

func (l Ledger) system() *record.Actor {
	return &record.Actor{Kind: "system", VouchedBy: "odin", VoucherID: l.Installation}
}

// by names who acts in this request.
func (l Ledger) by(ctx context.Context) *record.Actor {
	a := l.system()
	switch c := credential.From(ctx); {
	case c.User != "":
		a.Kind, a.ID = "person", c.User
	case c.Kind == credential.Key && c.Key != "":
		a.Kind, a.ID = "key", c.Key
	}
	return a
}

func target(run string) []record.Target { return []record.Target{{Type: "run", ID: run}} }

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func whole(name string, n int64) record.Member { return record.Field(name, record.WholeValue(n)) }
