package gleipnir_test

import (
	"testing"

	"github.com/iRavenIO/gleipnir"
)

// Every service declares its settings at the start and ends when one of them is not right.
func TestSettings(*testing.T) { gleipnir.Settings() }
