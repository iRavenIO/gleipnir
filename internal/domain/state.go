// Package domain holds the types and rules of a run, with no store and no HTTP.
package domain

import "github.com/iRavenIO/aviary/go/run"

// State is a state of a run.
type State = run.State

// The states of a run. The last four are ends.
const (
	Queued      State = "queued"
	Preparing         = run.Preparing
	Waiting           = run.Waiting
	Starting          = run.Starting
	Running           = run.Running
	Ending            = run.Ending
	Completed         = run.Completed
	Failed            = run.Failed
	Interrupted       = run.Interrupted
	// Lost is the end that the clusters give a run whose own cluster was silent for too long. Nothing starts it again.
	Lost State = "lost"
)

// Over tells whether a run in the state has ended.
func Over(s State) bool { return s == Lost || s.Ended() }

type move struct{ from, to State }

// moves are those of the base, without the state that no run has here, and the two out of the queue.
var moves = func() map[move]bool {
	out := map[move]bool{{Queued, Preparing}: true, {Queued, Interrupted}: true}
	for _, m := range run.Moves {
		if m.From != run.StateCutOff && m.To != run.StateCutOff {
			out[move{m.From, m.To}] = true
			if !m.From.Ended() {
				out[move{m.From, Lost}] = true
			}
		}
	}
	return out
}()

// Allowed tells whether a run may go from one state to the other.
func Allowed(from, to State) bool { return moves[move{from, to}] }

// TakesInputs tells whether a run in the state still takes inputs.
func TakesInputs(s State) bool { return s == Queued || s == Preparing || s == Waiting }
