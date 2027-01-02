package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOffer_Give(t *testing.T) {
	both, normal, isolated := []string{LevelNormal, LevelIsolated}, []string{LevelNormal}, []string{LevelIsolated}
	got := func(level, asked, by string) GivenLevel { return GivenLevel{level, asked, by} }
	for name, c := range map[string]struct {
		offer Offer
		asked string
		exact bool
		want  GivenLevel
	}{
		"offered":                      {Offer{Levels: normal}, "normal", false, got("normal", "normal", "")},
		"offered, exact":               {Offer{Levels: both}, "isolated", true, got("isolated", "isolated", "")},
		"offered, though served below": {Offer{Levels: both, ServeBelow: "normal", By: "usr_a"}, "isolated", false, got("isolated", "isolated", "")},
		"served below":                 {Offer{Levels: normal, ServeBelow: "normal", By: "usr_a"}, "isolated", false, got("normal", "isolated", "usr_a")},
		"served below, normal asked":   {Offer{Levels: normal, ServeBelow: "normal", By: "usr_a"}, "normal", false, got("normal", "normal", "")},
		"served below, exact":          {Offer{Levels: normal, ServeBelow: "normal", By: "usr_a"}, "isolated", true, GivenLevel{}},
		"missing":                      {Offer{Levels: normal}, "isolated", false, GivenLevel{}},
		"missing, exact":               {Offer{Levels: normal}, "isolated", true, GivenLevel{}},
		"never above":                  {Offer{Levels: isolated}, "normal", false, GivenLevel{}},
		"nothing below is there":       {Offer{Levels: isolated[:0], ServeBelow: "normal", By: "usr_a"}, "isolated", false, GivenLevel{}},
	} {
		t.Run(name, func(t *testing.T) {
			given, ok := c.offer.Give(c.asked, c.exact)
			require.Equal(t, c.want, given)
			require.Equal(t, c.want != GivenLevel{}, ok)
		})
	}
}

func TestMayAsk(t *testing.T) {
	rule := map[string]string{"*": "normal", "grp_a": "normal, isolated", "grp_b": "isolated"}
	for _, c := range []struct {
		rule   map[string]string
		groups []string
		level  string
		want   bool
	}{
		{nil, nil, "isolated", true},
		{rule, nil, "normal", true},
		{rule, nil, "isolated", false},
		{rule, []string{"grp_a"}, "isolated", true},
		{rule, []string{"grp_x", "grp_b"}, "isolated", true},
		{map[string]string{"grp_b": "isolated"}, []string{"grp_b"}, "normal", false},
		{map[string]string{"grp_b": "isolated"}, []string{"*"}, "isolated", false},
		{map[string]string{"*": ""}, nil, "normal", false},
	} {
		require.Equal(t, c.want, MayAsk(c.rule, c.groups, c.level), "%v", c)
	}
}
