package domain

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// RestoredCause is the cause of a run that the installation knows from a backup only.
const RestoredCause = "Restored from a backup; not known whether it ran."

// PlaceNumber is the number of a placement: the round and the position of its entry in the log of the clusters.
type PlaceNumber struct{ Round, Position int64 }

func (n PlaceNumber) String() string {
	return strconv.FormatInt(n.Round, 10) + "." + strconv.FormatInt(n.Position, 10)
}

var numberForm = regexp.MustCompile(`^[1-9][0-9]{0,14}\.[1-9][0-9]{0,14}$`)

// ReadPlaceNumber reads a number such as 2.17.
func ReadPlaceNumber(s string) (PlaceNumber, error) {
	if !numberForm.MatchString(s) {
		return PlaceNumber{}, fmt.Errorf("%q is no number of a placement", s)
	}
	round, position, _ := strings.Cut(s, ".")
	r, _ := strconv.ParseInt(round, 10, 64)
	p, _ := strconv.ParseInt(position, 10, 64)
	return PlaceNumber{r, p}, nil
}

// PlacementState is what the leader last said of a placement, or what is shown of it.
type PlacementState string

// The states of a placement. CutOff is only shown: the member has stopped calling.
const (
	Placed         PlacementState = "placed"
	PlacementEnded PlacementState = "ended"
	PlacementLost  PlacementState = "lost"
	CutOff         PlacementState = "cut_off"
)

// Placement is the copy of what the log of the clusters says of one run.
type Placement struct {
	Number      PlaceNumber
	Run, Member string
	State       PlacementState
	PlacedAt    int64
	// NeedsAt is when the member last fetched the run, StartedAt when it said that the run was made.
	NeedsAt, StartedAt, EndedAt *int64
	// CutOffAt is the last call of the process that had the run, when another one speaks for the member since.
	CutOffAt *int64

	Owner    string
	RunState State
	Limits   Limits
}

const (
	// SilentAfter is when a member that does not call counts as cut off.
	SilentAfter = 90 * time.Second
	// lateCreate is how long after its last fetch a member may still make the run, beforeWork the time for the steps before
	// the command begins, which is assumed, and WrongClock how wrong a clock may be.
	lateCreate = 10 * time.Minute
	beforeWork = time.Hour
	WrongClock = 10 * time.Minute
)

// SurelyEnded is the moment after which the run cannot live any more, though nobody reached its cluster since lastCall. The
// base ends a run at its own time limit.
func (p Placement) SurelyEnded(lastCall int64) int64 {
	return lastCall + (SilentAfter + lateCreate + beforeWork + WrongClock + time.Duration(p.Limits.TimeSeconds)*time.Second).Milliseconds()
}

// Shown gives the state to show at the moment now, for a member that called last at lastCall.
func (p Placement) Shown(now, lastCall int64) PlacementState {
	switch {
	case p.State != Placed || now-lastCall < SilentAfter.Milliseconds():
		return p.State
	case now > p.SurelyEnded(lastCall):
		return PlacementLost
	}
	return CutOff
}
