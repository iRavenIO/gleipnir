package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Report is what a member says of a run that it has.
type Report struct {
	On domain.Placement
	To domain.State
	// Output is the position of the last output that is kept, or zero.
	Output int64
	// Cause is for an end, and ExitStatus for one after a command that ended by itself.
	Cause      string
	ExitStatus *int64
}

// onTheWay are the states that a run passes on a cluster, in their order. Waiting is over when it starts.
var onTheWay = []domain.State{domain.Preparing, domain.Waiting, domain.Starting, domain.Running, domain.Ending}

func rank(s domain.State) int {
	for i, one := range onTheWay {
		if one == s {
			return i
		}
	}
	return len(onTheWay)
}

// step is the next state on the way from one to the other.
func (r Report) step(from domain.State) domain.State {
	// A command that gave a status did run.
	if domain.Allowed(from, r.To) && (r.ExitStatus == nil || from == domain.Ending) {
		return r.To
	}
	switch from {
	case domain.Starting:
		return domain.Running
	case domain.Running:
		return domain.Ending
	}
	return domain.Starting
}

// late keeps the end of a run that the clusters had given up. The run stays lost, and the first such end stands. A run that still goes on is to
// stop.
func (s *Store) late(ctx context.Context, r Report) (stop string, err error) {
	if !r.To.Ended() {
		return domain.LostCause, nil
	}
	b, err := json.Marshal(domain.LateEnd{State: r.To, Cause: r.Cause, ExitStatus: r.ExitStatus, At: s.now()})
	if err != nil {
		return "", err
	}
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE gleipnir_runs SET late = ? WHERE tenant_id = ? AND id = ? AND state = ? AND late IS NULL AND " + under,
		Args: append([]any{string(b), s.Tenant, r.On.Run, string(domain.Lost)}, s.number(r.On)...)})
	return "", err
}

// Report brings a run to the state that its member reports, through all states between. What is behind the state of the run changes
// nothing, and the first end stands. It gives the cause for which the member is to stop the run, or empty.
func (s *Store) Report(ctx context.Context, r Report) (stop string, err error) {
	for range len(onTheWay) + 3 {
		var state string
		err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT state, CASE WHEN stop_asked_at IS NULL THEN '' ELSE COALESCE(stop_cause, ?) END" +
			" FROM gleipnir_runs WHERE tenant_id = ? AND id = ? AND " + under,
			Args: append([]any{domain.StoppedCause, s.Tenant, r.On.Run}, s.number(r.On)...)}, &state, &stop)
		if errs.Is(err, "not_found") {
			return "", ErrNotPlaced
		}
		if err != nil {
			return "", err
		}
		from := domain.State(state)
		if from == domain.Lost && r.To != domain.Lost {
			return s.late(ctx, r)
		}
		if domain.Over(from) {
			return "", nil
		}
		if rank(from) >= rank(r.To) {
			return stop, nil
		}
		l, err := s.Log(ctx, r.On.Run)
		if err != nil {
			return "", err
		}
		m := Move{Run: r.On.Run, From: from, To: r.step(from), On: r.On, Position: 1}
		if n := len(l.Marks); n > 0 {
			m.Position = l.Marks[n-1].Position + 1
		}
		if from == domain.Running {
			m.Position = max(m.Position, r.Output+1)
		}
		if domain.Over(m.To) {
			m.Cause, m.ExitStatus = r.Cause, r.ExitStatus
		}
		if err := s.Move(ctx, m); err != nil && !errors.Is(err, ErrMoved) {
			return "", err
		}
	}
	return "", ErrMoved
}
