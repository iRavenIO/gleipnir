// Package tell sends the start and the end of every run to the queue.
package tell

import (
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/queue"
)

// The subjects.
const (
	Started = "odin.gleipnir.run.started"
	Ended   = "odin.gleipnir.run.ended"
)

// Of is what both events hold: ids and facts, and never output, a file or its name.
type Of struct {
	Run    string  `json:"run"`
	Owner  string  `json:"owner"`
	Parent string  `json:"parent,omitempty"`
	Origin *Origin `json:"origin,omitempty"`
	// Level is the level that the run was given, and Asked the one that it asked for.
	Level     string `json:"level"`
	Asked     string `json:"level_asked"`
	LoweredBy string `json:"level_lowered_by,omitempty"`
	Place     string `json:"place"`
}

// Origin names the thing for which a program started the run.
type Origin struct {
	Product string `json:"product"`
	ID      string `json:"id"`
}

// RunStarted is the data of Started.
type RunStarted struct {
	Of
	StartedAt string `json:"started_at"`
}

// RunEnded is the data of Ended.
type RunEnded struct {
	Of
	State domain.State `json:"state"`
	Cause *string      `json:"cause"`
	// StartedAt is null for a run whose command never ran.
	StartedAt *string `json:"started_at"`
	EndedAt   string  `json:"ended_at"`
	// ExitStatus is null for a command that did not end by itself.
	ExitStatus *int64 `json:"exit_status"`
}

func of(f store.Fact) Of {
	out := Of{Run: f.Run, Owner: f.Owner, Parent: f.Parent, Level: f.Level, Asked: f.Asked, LoweredBy: f.LoweredBy, Place: f.Place}
	if f.Origin != nil {
		out.Origin = &Origin{Product: f.Origin.Product, ID: f.Origin.ID}
	}
	return out
}

func moment(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z07:00") }

// started makes the message of a start. It has the same id each time.
func started(tenant string, f store.Fact) (queue.Message, error) {
	m, err := queue.Envelope(tenant, Started, queue.Actor{}, RunStarted{Of: of(f), StartedAt: moment(*f.StartedAt)}, time.UnixMilli(*f.StartedAt))
	m.ID = f.Run + ".started"
	return m, err
}

// ended makes the message of an end. Its id is that of the run.
func ended(tenant string, f store.Fact) (queue.Message, error) {
	data := RunEnded{Of: of(f), State: f.State, Cause: f.Cause, EndedAt: moment(*f.EndedAt), ExitStatus: f.ExitStatus}
	if f.StartedAt != nil {
		at := moment(*f.StartedAt)
		data.StartedAt = &at
	}
	no := false
	m, err := queue.EnvelopeTold(tenant, Ended, queue.Actor{}, data,
		queue.Told{About: &queue.About{Source: "gleipnir", Place: f.Place, Kind: queue.Finished, Subject: f.Run, Stranger: &no}}, time.UnixMilli(*f.EndedAt))
	m.ID = f.Run
	return m, err
}
