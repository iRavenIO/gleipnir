//go:build fakeplace

package app

import (
	"fmt"

	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/place/fake"
)

func openPlace(kind string) (place.Place, error) {
	if kind == "fake" {
		return fake.Place{}, nil
	}
	return nil, fmt.Errorf("GLEIPNIR_PLACE: there is no kind of place %q", kind)
}
