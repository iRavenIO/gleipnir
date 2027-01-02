package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOfProgram(t *testing.T) {
	require.True(t, ofProgram([]byte(`{"kind":"process","attrs":{"act":"exec","step":"opened","id":"main","argv":["true"]}}`)))
	require.False(t, ofProgram([]byte(`{"kind":"process","attrs":{"act":"exec","step":"opened","id":"prc_1"}}`)), "a further program")
	require.False(t, ofProgram([]byte(`{"kind":"run","attrs":{"id":"main","act":"exec"}}`)))
	require.False(t, ofProgram([]byte(`no`)))
}
