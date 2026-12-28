// Package store holds every SQL statement of Gleipnir. Each write may be sent twice and then changes nothing more.
package store

import (
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
)

var (
	// ErrMoved says that somebody else moved the run, or drives it now.
	ErrMoved = errors.New("store: the run was moved by another")
	// ErrTaken says that the position of a state's event belongs to another event. The run did not move.
	ErrTaken = errors.New("store: the position is taken")
	// ErrOtherRequest says that the idempotency key belongs to another request.
	ErrOtherRequest = errors.New("store: the key was used for another request")
	// ErrNoPlace says that there is no such place.
	ErrNoPlace = errors.New("store: no such place")
)

// Store reads and writes the tables for one tenant.
type Store struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Store) now() int64 { return s.Clock.Now().UnixMilli() }
