package domain

import (
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
)

func init() {
	errs.Register("run_depth", 409, "A run that was started by a run cannot start another.")
	errs.Register("wider_than_parent", 403, "A run cannot give a run more than it has itself.")
	errs.Register("parent_ended", 409, "The run that asks has ended, or it is to stop.")
}

// ParentCause is the cause of a run that ended because the run that started it did.
const ParentCause = "The run that started this one has ended or was stopped."

// Left is how much of its time limit a run has at a moment, in whole seconds. log is its own. The time begins with the command.
func (r Run) Left(log []Event, now int64) int64 {
	for _, e := range log {
		if e.State == Running {
			return r.Limits.TimeSeconds - (now-e.At)/time.Second.Milliseconds()
		}
	}
	return r.Limits.TimeSeconds
}

// Wider gives the first field in which a child would have more than the run that starts it, or an empty string. left is the
// time that the parent still has, in seconds.
func (r Run) Wider(level string, seconds, left int64, scopes []string) string {
	switch {
	case slices.ContainsFunc(scopes, func(s string) bool { return !covers(r.Scopes, s) }):
		return "scopes"
	case r.Level == LevelIsolated && level != LevelIsolated:
		return "level"
	case seconds > left:
		return "limits.time_seconds"
	}
	return ""
}
