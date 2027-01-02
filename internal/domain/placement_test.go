package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadPlaceNumber(t *testing.T) {
	n, err := ReadPlaceNumber("2.17")
	require.NoError(t, err)
	require.Equal(t, PlaceNumber{2, 17}, n)
	require.Equal(t, "2.17", n.String())
	for _, bad := range []string{"", "2", "2.", "0.1", "2.0", "2.01", "+2.1", "2.1.1", "2.1\n", "2.9999999999999999"} {
		_, err := ReadPlaceNumber(bad)
		require.Error(t, err, bad)
	}
}

func TestPlacement_Shown(t *testing.T) {
	p := Placement{State: Placed, Limits: Limits{TimeSeconds: 60}}
	surely := p.SurelyEnded(1000)
	require.EqualValues(t, 1000+(90+600+3600+600+60)*1000, surely)
	require.Equal(t, Placed, p.Shown(90_999, 1000))
	require.Equal(t, CutOff, p.Shown(91_000, 1000))
	require.Equal(t, CutOff, p.Shown(surely, 1000))
	require.Equal(t, PlacementLost, p.Shown(surely+1, 1000))
	p.State = PlacementEnded
	require.Equal(t, PlacementEnded, p.Shown(surely+1, 1000))
}

// Nothing leads out of lost, and every state on a cluster leads to it.
func TestLost_IsAnEnd(t *testing.T) {
	all := []State{Queued, Preparing, Waiting, Starting, Running, Ending, Completed, Failed, Interrupted, Lost}
	for _, s := range all {
		require.False(t, Allowed(Lost, s), s)
		require.Equal(t, s != Queued && !Over(s), Allowed(s, Lost), s)
	}
	require.True(t, Over(Lost))
}
