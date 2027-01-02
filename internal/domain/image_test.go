package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestImage(t *testing.T) {
	for _, name := range []string{"standard", "skein-3.13", "a", "0_b", strings.Repeat("a", 63)} {
		require.True(t, ImageAllowed(name), name)
	}
	for _, name := range []string{"", "A", "-a", "a/b", "a:1", "ghcr.io/a/b", "a@sha256:0", "a b", "a\n", strings.Repeat("a", 64)} {
		require.False(t, ImageAllowed(name), name)
	}
	require.True(t, Offer{}.HasImage(ImageStandard), "a place that told nothing")
	require.False(t, Offer{}.HasImage("other"))
	require.True(t, Offer{Images: []string{"other"}}.HasImage("other"))
	require.False(t, Offer{Images: []string{}}.HasImage(ImageStandard), "a place that has none")
}
