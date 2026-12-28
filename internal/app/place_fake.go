//go:build fakeplace

package app

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/place/fake"
	"github.com/iRavenIO/odin/pkg/logx"
)

// openPlace opens the place of a kind, and gives the names of the adapters that it offers. GLEIPNIR_ADAPTERS is a folder
// with a folder of programs for each of them.
func openPlace(kind string) (at place.Place, adapters []string, err error) {
	// A test of the log lines gives a secret here, which it must find in the log.
	if line := os.Getenv("GLEIPNIR_TEST_SECRET"); line != "" {
		logx.Event(context.Background(), "place.planted", logx.Code(logx.Word(line)))
	}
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
