//go:build fakeplace

package app

import (
	"context"
	"fmt"
	"os"

	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/place/fake"
	"github.com/iRavenIO/odin/pkg/logx"
)

// openPlace opens the place of a kind.
func openPlace(kind string) (place.Place, error) {
	// A test of the log lines gives a secret here, which it must find in the log.
	if line := os.Getenv("GLEIPNIR_TEST_SECRET"); line != "" {
		logx.Event(context.Background(), "place.planted", logx.Code(logx.Word(line)))
	}
	if kind == "fake" {
		return fake.Place{}, nil
	}
	return nil, fmt.Errorf("GLEIPNIR_PLACE: there is no kind of place %q", kind)
}
