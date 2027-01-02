package domain

import (
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
)

func init() {
	errs.Register("level_unavailable", 409, "No place offers this level.")
	errs.Register("level_not_allowed", 403, "The caller may not ask for this level.")
}

const (
	// LevelNormal is the level of an ordinary pod, which shares the kernel of its node.
	LevelNormal = "normal"
	// LevelIsolated is the level of a pod in a small machine of its own.
	LevelIsolated = "isolated"
)

// Levels are all that there are.
func Levels() []string { return []string{LevelNormal, LevelIsolated} }

// Offer is what a place has for a run: its levels and its images.
type Offer struct {
	Levels []string
	// Images are the names that the place told, or nil if it told none.
	Images []string
	// ServeBelow is empty or LevelNormal: the level at which a run that asks for LevelIsolated runs where that one is missing.
	ServeBelow string
	// By is the administrator who set ServeBelow.
	By string
}

// GivenLevel is the level that a run asked for and the one that it got. LoweredBy is the administrator who allowed a lower
// one, and empty for a run that got what it asked for.
type GivenLevel struct {
	Level, Asked, LoweredBy string
}

// Give chooses the level of a run. exact refuses a lower one. It gives false when the place has no level for the run.
func (o Offer) Give(asked string, exact bool) (GivenLevel, bool) {
	switch {
	case slices.Contains(o.Levels, asked):
		return GivenLevel{Level: asked, Asked: asked}, true
	case asked == LevelIsolated && !exact && o.ServeBelow == LevelNormal && slices.Contains(o.Levels, LevelNormal):
		return GivenLevel{Level: LevelNormal, Asked: asked, LoweredBy: o.By}, true
	}
	return GivenLevel{}, false
}

// Everybody is the name that stands for all callers in the rule of who may ask for which level.
const Everybody = "*"

// MayAsk tells whether a caller of these groups may ask for a level. rule has the levels of a group, with commas between
// them. Without a rule everybody may ask for every level.
func MayAsk(rule map[string]string, groups []string, level string) bool {
	if len(rule) == 0 {
		return true
	}
	for group, allowed := range rule {
		if group != Everybody && !slices.Contains(groups, group) {
			continue
		}
		for l := range strings.SplitSeq(allowed, ",") {
			if strings.TrimSpace(l) == level {
				return true
			}
		}
	}
	return false
}
