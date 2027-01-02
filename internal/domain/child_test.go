package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWider(t *testing.T) {
	for _, c := range []struct {
		parent, child string
		seconds       int64
		want          string
	}{
		{LevelNormal, LevelNormal, 30, ""},
		{LevelNormal, LevelIsolated, 30, ""},
		{LevelIsolated, LevelIsolated, 30, ""},
		{LevelIsolated, LevelNormal, 30, "level"},
		{LevelNormal, LevelNormal, 31, "limits.time_seconds"},
	} {
		require.Equal(t, c.want, Run{GivenLevel: GivenLevel{Level: c.parent}}.Wider(c.child, c.seconds, 30), c)
	}
}

func TestLeft_CountsFromTheCommand(t *testing.T) {
	r := Run{Limits: Limits{TimeSeconds: 60}}
	log := []Event{{State: Queued, At: 1000}, {State: Running, At: 50_000}, {State: Ending, At: 70_000}}
	require.EqualValues(t, 60, r.Left(log[:1], 900_000))
	require.EqualValues(t, 40, r.Left(log, 70_999))
	require.EqualValues(t, -10, r.Left(log, 120_000))
}
