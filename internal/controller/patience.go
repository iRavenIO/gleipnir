package controller

import (
	"time"
)

const (
	// UsualPatience is how long a member goes on without a word from a leader, unless another value is set.
	UsualPatience = 2 * time.Hour
	// LeastPatience is the shortest that can be set. A leader is found again in much less.
	LeastPatience = 10 * time.Minute
	MostPatience  = 24 * time.Hour
	// lostLater is how much longer than the patience the leader waits, for a clock that is wrong.
	lostLater = 10 * time.Minute
	// keepFor is how long after a report the word of the leader is good for making a run.
	keepFor = 90 * time.Second
)

const (
	cutOffCause  = "The cluster did not reach the leader of the clusters for so long that it ended its runs itself."
	notKeptCause = "The leader of the clusters counts on this run no more, so the cluster ended it."
)

// patience is what a member knows of its leader. It counts on the member's own clock, from the moment at which it sent a report that was answered.
type patience struct {
	// heard is the newest value that the leader gave, and inUse the one that holds here: the smaller of the old and the new one, until every
	// member has confirmed the new one.
	heard, inUse time.Duration
	answered     time.Time
	keep         map[place]bool
}

// place names one placement of a run.
type place struct{ Run, Number string }

// took notes the answer to a report that was sent at a moment.
func (p *patience) took(sent time.Time, a Answer) {
	if a.Settled || p.inUse == 0 {
		p.inUse = a.Patience
	} else {
		p.inUse = min(p.inUse, a.Patience)
	}
	p.heard, p.answered, p.keep = a.Patience, sent, map[place]bool{}
	for _, w := range a.Keep {
		p.keep[w] = true
	}
}

// over says that the runs of this member must end. One that never had an answer has no run from a leader.
func (p *patience) over(now time.Time) bool {
	return !p.answered.IsZero() && now.Sub(p.answered) >= p.inUse
}

// mayMake says that the leader counted on a run here a moment ago.
func (p *patience) mayMake(of place, now time.Time) bool {
	return p.keep[of] && now.Sub(p.answered) < keepFor
}
