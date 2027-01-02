package controller

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/placement"
)

// Report is what a member tells its leader every 20 seconds.
type Report struct {
	Member string
	// Runs are those that the member has and whose end is not told yet.
	Runs []Here
	Free int
	// Patience is the newest value that the member heard and keeps in its own cluster.
	Patience time.Duration
}

// Here is a run at a member.
type Here struct {
	place
	State State
}

// Answer is what the leader says to a report. A run that stands in neither list is one that its log does not know: it goes on, and nothing
// is made for it.
type Answer struct {
	Keep, Stop []place
	Patience   time.Duration
	// Settled says that every member has confirmed this patience.
	Settled bool
}

// leading is what a leader knows of the members beside its log. It begins anew with each term.
type leading struct {
	log *placement.Log
	// set is the patience that the administrator wants.
	set       time.Duration
	term      uint64
	since     time.Time
	heard     map[string]time.Time
	confirmed map[string]time.Duration
}

var errNoLeader = errors.New("controller: no leader was reached")

// begins forgets what was heard before this term. The moment of the election then stands for the last contact of every member.
func (l *leading) begins(now time.Time) error {
	if !l.log.IsLeader() {
		return errNoLeader
	}
	if term := l.log.Term(); l.term != term {
		l.term, l.since, l.heard, l.confirmed = term, now, map[string]time.Time{}, map[string]time.Duration{}
	}
	return nil
}

// report takes the word of a member that the leader received at a moment.
func (l *leading) report(r Report, now time.Time) (a Answer, err error) {
	if err := l.begins(now); err != nil {
		return a, err
	}
	l.heard[r.Member], l.confirmed[r.Member] = now, r.Patience
	known := map[string]placement.Item{}
	for _, i := range l.log.Items() {
		known[i.ID] = i
	}
	for _, h := range r.Runs {
		i, there := known[h.Run]
		n, err := domain.ReadPlaceNumber(h.Number)
		switch {
		case err != nil || !there || uint64(n.Round) != l.log.Round():
			// It is of an older round, or of a log that lost entries. Neither touches what runs.
		case i.State == placement.Placed && i.Member == r.Member && l.log.Number(i) == n:
			a.Keep = append(a.Keep, h.place)
		default:
			a.Stop = append(a.Stop, h.place)
		}
	}
	patience, before := l.log.Patience()
	if patience == 0 {
		// A value counts only when the log has it: the next leader must know what a member was told.
		return a, errNoLeader
	}
	a.Patience, a.Settled = patience, before == 0
	return a, nil
}

// watch brings the patience into the log, and writes that the runs of a member are lost that was silent for longer than it. all are the members
// whose word is awaited. What a member at this leader has is never lost: self reports through a call in this process.
func (l *leading) watch(now time.Time, self string, all []string) error {
	if err := l.begins(now); err != nil {
		return err
	}
	patience, before := l.log.Patience()
	if patience != l.set {
		if _, err := l.log.Propose(placement.Entry{Kind: placement.Patience, Seconds: int64(l.set / time.Second)}); err != nil {
			return err
		}
		patience, before = l.log.Patience()
	}
	if before != 0 && len(all) > 0 && !slices.ContainsFunc(all, func(m string) bool { return l.confirmed[m] != patience }) {
		if _, err := l.log.Propose(placement.Entry{Kind: placement.Settled, Seconds: int64(patience / time.Second)}); err != nil {
			return err
		}
		patience, before = l.log.Patience()
	}
	for _, i := range l.log.Items() {
		if i.State != placement.Placed || i.Member == self {
			continue
		}
		contact := l.since
		if at := l.heard[i.Member]; at.After(contact) {
			contact = at
		}
		if now.Sub(contact) < max(patience, before)+lostLater {
			continue
		}
		contact = contact.UTC()
		if _, err := l.log.Propose(placement.Entry{Kind: placement.Lost, Run: i.ID, Position: i.Position, Contact: &contact}); err != nil {
			return err
		}
	}
	return nil
}

// report tells the leader what is here, and keeps its answer.
func (c *Controller) report(ctx context.Context, all []Assignment) error {
	r := Report{Member: c.Member, Free: c.API.free, Patience: c.patience.heard}
	if c.Home != "" {
		// Only what the next copy would know as well counts as confirmed.
		r.Patience = time.Duration(c.shown.PatienceHeard) * time.Second
	}
	for _, a := range all {
		if a.Status.State != Reported {
			r.Runs = append(r.Runs, Here{place{a.Spec.Run, a.Spec.Number}, a.Status.State})
		}
	}
	sent := c.Work.Clock.Now()
	c.reported = sent
	ask := c.ask
	if ask == nil {
		ask = c.own
	}
	a, err := ask(ctx, r)
	if err != nil {
		return err
	}
	c.patience.took(sent, a)
	for _, s := range a.Stop {
		if i := slices.IndexFunc(all, func(a Assignment) bool { return a.Spec.Run == s.Run && a.Spec.Number == s.Number }); i >= 0 && all[i].Spec.Stop == "" {
			err = errors.Join(err, c.stop(ctx, all[i].Meta.Namespace, s.Run, notKeptCause))
		}
	}
	return err
}

// hear reports to the leader. That there is none is no fault of this turn: the patience counts it.
func (c *Controller) hear(ctx context.Context, all []Assignment) error {
	err := c.report(ctx, all)
	if errors.Is(err, errNoLeader) {
		return nil
	}
	return err
}

// keeps says that a run may be made now: the leader counted on it a moment ago.
func (c *Controller) keeps(run, number string) bool {
	return c.patience.mayMake(place{run, number}, c.Work.Clock.Now())
}

// own is the leader in this process. A log that stays open when the vote has gone to another member leads nobody.
func (c *Controller) own(_ context.Context, r Report) (Answer, error) {
	if c.log == nil || !c.alone() {
		return Answer{}, errNoLeader
	}
	return c.leads().report(r, c.Work.Clock.Now())
}

func (c *Controller) leads() *leading {
	if c.leading == nil || c.leading.log != c.log {
		c.leading = &leading{log: c.log}
	}
	// What an administrator signed counts before the setting of this cluster.
	c.leading.set = cmp.Or(c.Patience, UsualPatience)
	if c.list != nil && c.list.Patience > 0 {
		c.leading.set = time.Duration(c.list.Patience) * time.Second
	}
	return c.leading
}

// alone says that this member is the only one with a vote. It is its own leader then, and no other cluster places the same work. So it keeps no
// patience, also when it knows the list from an earlier start only.
func (c *Controller) alone() bool {
	if c.list != nil {
		return c.list.Voter == c.Member
	}
	return c.Standing.Alone
}

// cutOff ends the runs of this member when it reached no leader for longer than the patience. The runs go on until then.
func (c *Controller) cutOff(ctx context.Context, all []Assignment) error {
	if c.alone() || !c.patience.over(c.Work.Clock.Now()) {
		return nil
	}
	var failed error
	for _, a := range all {
		if a.Status.State != Ended && a.Status.State != Reported && a.Spec.Stop == "" {
			failed = errors.Join(failed, c.stop(ctx, a.Meta.Namespace, a.Spec.Run, cutOffCause))
		}
	}
	return failed
}
