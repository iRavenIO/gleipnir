package sets

import (
	"context"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

// report sees to the report of a set whose lines have all ended, and ends the set after it.
func (k *Keeper) report(ctx context.Context, s domain.Set, lines []domain.Line, report domain.Line) (bool, error) {
	switch report.State {
	case domain.LineRunning:
		return false, nil
	case domain.LineWaiting:
		return true, k.Store.Admit(ctx, s.ID, report.Number)
	}
	to, cause := outcome(lines)
	also := ""
	if to != domain.SetCompleted {
		also = " " + cause
	}
	switch {
	case s.StopAsked:
		to, cause = domain.SetInterrupted, domain.StoppedSetCause
	case report.State == domain.LineFailed:
		to, cause = domain.SetFailed, "The report failed. "+text(report.Cause)+also
	case report.State == domain.LineInterrupted:
		if to != domain.SetFailed {
			to = domain.SetInterrupted
		}
		cause = "The report was interrupted. " + text(report.Cause) + also
	default:
		parts, err := k.Store.Result(ctx, report.Run)
		if err != nil {
			return false, err
		}
		if domain.Named(parts, domain.ReportFile) == nil {
			to, cause = domain.SetFailed, "The report failed. The adapter gave no "+domain.ReportFile+"."+also
		}
	}
	return true, k.Store.EndSet(ctx, s.ID, domain.SetReporting, to, cause)
}
