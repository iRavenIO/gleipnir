//go:build !fakeplace

package app

import (
	"errors"
	"fmt"

	"github.com/iRavenIO/gleipnir/internal/place"
)

// openPlace opens the place of a kind, and gives the names of the adapters that it offers.
func openPlace(kind string) (at place.Place, adapters []string, err error) {
	if kind == "fake" {
		return nil, nil, errors.New("GLEIPNIR_PLACE: the place fake closes nothing in and is only in a program built for tests")
	}
	return nil, nil, fmt.Errorf("GLEIPNIR_PLACE: there is no kind of place %q", kind)
}
