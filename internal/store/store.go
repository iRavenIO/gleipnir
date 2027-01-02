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
	// ErrOtherRequest says that the idempotency key belongs to another request.
	ErrOtherRequest = errors.New("store: the key was used for another request")
	// ErrParentOver says that the run that starts another has ended or is to stop.
	ErrParentOver = errors.New("store: the run that started this one is over")
	// ErrOriginClosed says that no run can begin for the origin any more.
	ErrOriginClosed = errors.New("store: the origin is closed")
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
