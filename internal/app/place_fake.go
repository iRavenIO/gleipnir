//go:build fakeplace

package app

import (
	"errors"
	"fmt"
	"os"

	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/place/fake"
)

// openPlace opens the place of a kind, and gives the names of the adapters that it offers. GLEIPNIR_ADAPTERS is a folder
// with a folder of programs for each of them.
func openPlace(kind string) (at place.Place, adapters []string, err error) {
	if kind == "fake" {
		f := fake.Place{Adapters: os.Getenv("GLEIPNIR_ADAPTERS")}
		if f.Adapters != "" {
			found, err := os.ReadDir(f.Adapters)
			if err != nil {
				return nil, nil, errors.New("GLEIPNIR_ADAPTERS is not a folder")
			}
			for _, d := range found {
				adapters = append(adapters, d.Name())
			}
		}
		return f, adapters, nil
	}
	return nil, nil, fmt.Errorf("GLEIPNIR_PLACE: there is no kind of place %q", kind)
}
