// Package sets drives sets: the plan, its lines, then the report. A set creates ordinary runs through the store and knows nothing of
// places. Every step is a conditional write, so several copies may work on one set, and a new copy goes on where one was
// lost.
package sets

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	page = 50
	// mostSteps is how many steps one look takes in a set that changes with each of them.
	mostSteps = 10
)

// Keeper is one copy of the service.
type Keeper struct {
	Store *store.Store
	Files files.Store
	// Every is the time between two looks at the sets.
	Every time.Duration
	// Patience is how long a set waits for the next part of its folder, and InputsIn how long for all of it.
	Patience, InputsIn time.Duration
}

// Run works until ctx ends.
func (k *Keeper) Run(ctx context.Context) {
	t := time.NewTicker(k.Every)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := k.look(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "sets.look_failed", logx.ErrorKind("store"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

func (k *Keeper) look(ctx context.Context) error {
	var failed error
	for after := ""; ; {
		live, err := k.Store.LiveSets(ctx, after, page)
		if err != nil {
			return err
		}
		for _, s := range live {
			after = s.ID
			// A set that cannot go on holds up no other.
			if err := k.goOn(ctx, s); err != nil {
				failed = err
			}
		}
		if len(live) < page {
			return failed
		}
	}
}

func (k *Keeper) goOn(ctx context.Context, s domain.Set) error {
	for range mostSteps {
		changed, err := k.step(ctx, s)
		if err != nil || !changed {
			return err
		}
		now, err := k.Store.Set(ctx, s.Owner, s.ID)
		if err != nil || now == nil || now.State.Ended() {
			return err
		}
		s = *now
	}
	return nil
}

// step does what the set as it stands asks for, and tells whether something changed.
func (k *Keeper) step(ctx context.Context, s domain.Set) (bool, error) {
	lines, err := k.Store.Lines(ctx, s.ID)
	if err != nil {
		return false, err
	}
	if len(lines) == 0 {
		return false, errors.New("sets: a set has no plan")
	}
	for _, l := range lines {
		if l.State != domain.LineRunning {
			continue
		}
		if ended, err := k.follow(ctx, s, l); ended || err != nil {
			return ended, err
		}
	}
	if s.StopAsked {
		for _, l := range lines {
			if l.State == domain.LineWaiting {
				return true, k.Store.StopWaiting(ctx, s.ID)
			}
		}
	}
	if s.State == domain.SetPlanning {
		return k.plan(ctx, s, lines[0])
	}
	plan := lines[1:]
	if n := len(plan) - 1; n >= 0 && plan[n].Number == domain.ReportLine {
		return k.report(ctx, s, plan[:n], plan[n])
	}
	return k.lines(ctx, s, plan)
}

// follow sees to the run of a line that is running, and tells whether the line ended.
func (k *Keeper) follow(ctx context.Context, s domain.Set, l domain.Line) (bool, error) {
	r, err := k.Store.LineRun(ctx, s, l)
	if err != nil {
		return false, err
	}
	if !r.State.Ended() {
		if s.StopAsked {
			return false, k.Store.AskStop(ctx, r, domain.StoppedCause)
		}
		return false, nil
	}
	to, cause := domain.LineState(r.State), ""
	if r.Cause != nil {
		cause = *r.Cause
	}
	if l.Number > 0 && !r.IsReport() && r.State == domain.Failed && r.ExitStatus != nil && *r.ExitStatus == domain.StatusWaits {
		cause = domain.WaitsCause
	}
	return true, k.Store.EndLine(ctx, s.ID, l.Number, domain.LineRunning, to, cause)
}

func (k *Keeper) plan(ctx context.Context, s domain.Set, plan domain.Line) (bool, error) {
	end := func(to domain.SetState, cause string) (bool, error) {
		return true, k.Store.EndSet(ctx, s.ID, domain.SetPlanning, to, cause)
	}
	switch plan.State {
	case domain.LineRunning:
		return false, nil
	case domain.LineWaiting:
		return k.folder(ctx, s)
	}
	switch {
	case s.StopAsked:
		return end(domain.SetInterrupted, domain.StoppedSetCause)
	case plan.State == domain.LineFailed:
		return end(domain.SetFailed, "The plan failed. "+text(plan.Cause))
	case plan.State == domain.LineInterrupted:
		return end(domain.SetInterrupted, "The plan was interrupted. "+text(plan.Cause))
	}
	lines, err := k.read(ctx, s, plan.Run)
	var broken *domain.PlanError
	if errors.As(err, &broken) {
		return end(domain.SetFailed, broken.Error())
	}
	if err != nil {
		return false, err
	}
	if err := k.Store.AddLines(ctx, s.ID, lines); err != nil {
		return false, err
	}
	return true, k.Store.BeginLines(ctx, s.ID)
}

// folder starts the plan once the whole folder is there, and ends it when the folder does not come.
func (k *Keeper) folder(ctx context.Context, s domain.Set) (bool, error) {
	parts, err := k.Store.Parts(ctx, s.ID, domain.Workspace)
	if err != nil {
		return false, err
	}
	have, last := int64(0), s.CreatedAt
	for _, p := range parts {
		have, last = have+p.Bytes, p.At
	}
	declared := s.Inputs.Workspace.Bytes
	if have == declared {
		return true, k.Store.Admit(ctx, s.ID, 0)
	}
	now := k.Store.Clock.Now().UnixMilli()
	if now-last > k.Patience.Milliseconds() || now-s.CreatedAt > k.InputsIn.Milliseconds() {
		return true, k.Store.EndLine(ctx, s.ID, 0, domain.LineWaiting, domain.LineFailed, domain.NotArrived(have, declared))
	}
	return false, nil
}

// read reads the plan that the run of a plan gave.
func (k *Keeper) read(ctx context.Context, s domain.Set, run string) ([]domain.PlanLine, error) {
	parts, err := k.Store.Result(ctx, run)
	if err != nil {
		return nil, err
	}
	for _, p := range parts {
		if p.Name != domain.PlanFile {
			continue
		}
		if p.Bytes > domain.MostPlanBytes {
			return nil, &domain.PlanError{Rule: "plan_too_large"}
		}
		if p.Bytes == 0 {
			return domain.ReadPlan(nil)
		}
		r, err := k.Files.Get(ctx, files.Result(files.OfRun(domain.Run{ID: run, Set: s.ID}), p.Number))
		if err != nil {
			return nil, err
		}
		defer func() { _ = r.Close() }()
		b := make([]byte, p.Bytes)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		return domain.ReadPlan(b)
	}
	return nil, &domain.PlanError{Rule: "plan_missing"}
}

func (k *Keeper) lines(ctx context.Context, s domain.Set, lines []domain.Line) (bool, error) {
	running := 0
	var waiting []domain.Line
	for _, l := range lines {
		switch l.State {
		case domain.LineRunning:
			running++
		case domain.LineWaiting:
			waiting = append(waiting, l)
		}
	}
	if room := min(domain.LinesAtOnce-running, len(waiting)); room > 0 {
		for _, l := range waiting[:room] {
			if err := k.Store.Admit(ctx, s.ID, l.Number); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	if running+len(waiting) > 0 {
		return false, nil
	}
	if s.StopAsked {
		return true, k.Store.EndSet(ctx, s.ID, domain.SetRunning, domain.SetInterrupted, domain.StoppedSetCause)
	}
	return true, k.Store.BeginReport(ctx, s.ID)
}

// outcome is how a set ends by its lines, which have all ended.
func outcome(lines []domain.Line) (domain.SetState, string) {
	var failed, interrupted []domain.Line
	for _, l := range lines {
		switch l.State {
		case domain.LineFailed:
			failed = append(failed, l)
		case domain.LineInterrupted:
			interrupted = append(interrupted, l)
		}
	}
	switch {
	case len(failed) > 0:
		return domain.SetFailed, which(failed, len(lines), "failed")
	case len(interrupted) > 0:
		return domain.SetInterrupted, which(interrupted, len(lines), "were interrupted")
	}
	return domain.SetCompleted, "Every line ended well."
}

func which(lines []domain.Line, all int, what string) string {
	return fmt.Sprintf("%d of %d lines %s, the first is %s.", len(lines), all, what, lines[0].Name)
}

func text(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
