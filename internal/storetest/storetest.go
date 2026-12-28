// Package storetest is for tests only: it places runs without a controller and without `gleipnir follow`.
package storetest

import (
	"testing"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
)

// Copy speaks for the member.
const Copy = "cpy_test"

// Place places a queued run on the member with this name, under the next number.
func Place(t testing.TB, s *store.Store, name, run string) domain.Placement {
	t.Helper()
	member, last, err := s.Speak(t.Context(), name, Copy, time.Hour)
	if err != nil || member == "" {
		t.Fatalf("nobody speaks for %q: %v", name, err)
	}
	p := domain.Placement{Number: domain.PlaceNumber{Position: last + 1}, Run: run, Member: member}
	if err := s.PlaceInside(t.Context(), Copy, p); err != nil {
		t.Fatal(err)
	}
	return p
}

// On gives the placement of a run on the member with this name.
func On(t testing.TB, s *store.Store, name, run string) domain.Placement {
	t.Helper()
	member, _, err := s.Speak(t.Context(), name, Copy, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.Log(t.Context(), run)
	if err != nil {
		t.Fatal(err)
	}
	return domain.Placement{Number: l.Number, Run: run, Member: member}
}

// GoOn moves a run without output through states, from the queue on or from where it stands.
func GoOn(t testing.TB, s *store.Store, name, run string, states ...domain.State) {
	t.Helper()
	for _, to := range states {
		l, err := s.Log(t.Context(), run)
		if err != nil {
			t.Fatal(err)
		}
		last := l.Marks[len(l.Marks)-1]
		if to == domain.Preparing {
			Place(t, s, name, run)
			continue
		}
		m := store.Move{Run: run, From: last.State, To: to, On: On(t, s, name, run), Position: last.Position + 1}
		if to.Ended() {
			m.Cause = "An end."
		}
		if err := s.Move(t.Context(), m); err != nil {
			t.Fatal(err)
		}
	}
}
