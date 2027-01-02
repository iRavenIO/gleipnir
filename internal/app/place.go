//go:build !fakeplace

package app

import (
	"errors"
	"fmt"

	"github.com/iRavenIO/gleipnir/internal/place"
)

// openPlace opens the place of a kind.
func openPlace(kind string) (place.Place, error) {
	if kind == "fake" {
		return nil, errors.New("GLEIPNIR_PLACE: the place fake closes nothing in and is only in a program built for tests")
	}
	return nil, fmt.Errorf("GLEIPNIR_PLACE: there is no kind of place %q", kind)
}
