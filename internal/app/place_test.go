//go:build !fakeplace

package app

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFollow_AnOrdinaryBuildRefusesTheFakePlace(t *testing.T) {
	for name, value := range map[string]string{"ODIN_NAME": "dev", "ODIN_BASE_URL": "http://127.0.0.1:1", "ODIN_TENANT_ID": "tnt_a",
		"ODIN_GLEIPNIR_DB_URL": "http://127.0.0.1:1", "ODIN_CACHE_URL": "redis://127.0.0.1:1", "GLEIPNIR_PLACE": "fake",
		"ODIN_QUEUE_URL": "nats://127.0.0.1:1", "ODIN_KEYSERVICE_URL": "http://127.0.0.1:1", "ODIN_KEYSERVICE_ROLE": "a"} {
		t.Setenv(name, value)
	}
	require.ErrorContains(t, Run(t.Context(), "follow"), "only in a program built for tests")
}
