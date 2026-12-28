package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// KindFlow is a set that runs a folder with a workflow: one scenario of it, or all.
	KindFlow = "flow"
	// PlanFile is the named output in which an adapter lists the lines.
	PlanFile = "plan.json"
	// MostPlanBytes is how large a plan may be.
	MostPlanBytes = 1 << 20
	// LinesAtOnce is how many lines of one set run at once.
	LinesAtOnce = 2
	// StatusWaits is the exit status by which a line says that it waits for a person.
	StatusWaits = 75

	// StoppedSetCause is the cause of a set that its owner stopped, and WaitsCause that of a line that waits for a person.
	StoppedSetCause = "The set was stopped by its owner."
	WaitsCause      = "This scenario waits for a person, which this version cannot do."

	mostLines    = 1000
	mostScenario = 200
)

// SetState is a state of a set.
type SetState string

// The states of a set. The last three are ends.
const (
	SetPlanning    SetState = "planning"
	SetRunning     SetState = "running"
	SetCompleted   SetState = "completed"
	SetFailed      SetState = "failed"
	SetInterrupted SetState = "interrupted"
)

// Ended tells whether the state is an end.
func (s SetState) Ended() bool { return s == SetCompleted || s == SetFailed || s == SetInterrupted }

// LineState is a state of a line, or of the plan of a set.
type LineState string

// The states of a line. The last three are ends.
const (
	LineWaiting     LineState = "waiting"
	LineRunning     LineState = "running"
	LineCompleted   LineState = "completed"
	LineFailed      LineState = "failed"
	LineInterrupted LineState = "interrupted"
)

// Ended tells whether the state is an end.
func (s LineState) Ended() bool { return s != LineWaiting && s != LineRunning }

// SetRequest is what a caller asks for. An empty Level or Place is chosen by the installation.
type SetRequest struct {
	Kind     string `json:"kind"`
	Adapter  string `json:"adapter"`
	Scenario string `json:"scenario"`
	Level    string `json:"level"`
	Limits   Limits `json:"limits"`
	Place    string `json:"place"`
	Inputs   Inputs `json:"inputs"`
}

// Check returns the first field that is not allowed, or an empty string. Whether the place offers the adapter is asked
// elsewhere.
func (r SetRequest) Check() string {
	switch {
	case r.Kind != KindFlow:
		return "kind"
	case r.Adapter == "":
		return "adapter"
	case !scenarioAllowed(r.Scenario):
		return "scenario"
	case r.Level != "" && !levels[r.Level]:
		return "level"
	case r.Limits.check() != "":
		return r.Limits.check()
	case r.Inputs.Workspace == nil:
		return "inputs.workspace"
	}
	return r.Inputs.check()
}

// scenarioAllowed refuses what an adapter could take for an option.
func scenarioAllowed(s string) bool {
	return s != "" && utf8.RuneCountInString(s) <= mostScenario && utf8.ValidString(s) && !strings.HasPrefix(s, "-") && !strings.ContainsFunc(s, unicode.IsControl)
}

// Set is a group of runs of one folder.
type Set struct {
	ID, Owner, Kind, Adapter, Scenario, Level string
	Limits                                    Limits
	Inputs                                    Inputs
	Place                                     string
	State                                     SetState
	Cause                                     *string
	StopAsked                                 bool
	CreatedAt                                 int64
	EndedAt                                   *int64
}

// Line is one line of a set, or its plan, which has the number 0 and no name. Run is empty before the line has one.
type Line struct {
	Number int
	Name   string
	State  LineState
	Cause  *string
	Run    string
}

// PlanLine is what a plan says of one line.
type PlanLine struct {
	Name    string
	Command []string
}

// The rules of a plan.
var planRules = map[string]string{
	"plan_missing":      "the adapter gave no plan.json",
	"plan_too_large":    "it is larger than 1 MiB",
	"plan_unreadable":   "it is not the JSON of a plan",
	"plan_empty":        "it has no line",
	"unknown_field":     "it has a field that this version does not know",
	"needs_unsupported": "a line waits for another, which this version cannot do",
	"too_many_lines":    "it has more than 1,000 lines",
	"line_name":         "the name of a line is not 1 to 64 characters of a-z, 0-9, - and _",
	"line_twice":        "two lines have one name",
	"line_command":      "a line has no command, or one that is not allowed",
}

// PlanError says which rule a plan breaks.
type PlanError struct{ Rule string }

func (e *PlanError) Error() string {
	return "The plan was refused by the rule " + e.Rule + ": " + planRules[e.Rule] + "."
}

var lineName = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)

// ReadPlan reads a plan.json. The error of a plan that breaks a rule is a *PlanError.
func ReadPlan(b []byte) ([]PlanLine, error) {
	var plan struct {
		Lines []struct {
			Name    string          `json:"name"`
			Command []string        `json:"command"`
			Needs   json.RawMessage `json:"needs"`
		} `json:"lines"`
	}
	if len(b) > MostPlanBytes {
		return nil, &PlanError{"plan_too_large"}
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&plan); err != nil {
		if strings.Contains(err.Error(), "unknown field") {
			return nil, &PlanError{"unknown_field"}
		}
		return nil, &PlanError{"plan_unreadable"}
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) || !utf8.Valid(b) {
		return nil, &PlanError{"plan_unreadable"}
	}
	switch n := len(plan.Lines); {
	case n == 0:
		return nil, &PlanError{"plan_empty"}
	case n > mostLines:
		return nil, &PlanError{"too_many_lines"}
	}
	out := make([]PlanLine, len(plan.Lines))
	seen := map[string]bool{}
	for i, l := range plan.Lines {
		switch {
		case l.Needs != nil:
			return nil, &PlanError{"needs_unsupported"}
		case !lineName.MatchString(l.Name):
			return nil, &PlanError{"line_name"}
		case seen[l.Name]:
			return nil, &PlanError{"line_twice"}
		case !commandAllowed(l.Command):
			return nil, &PlanError{"line_command"}
		}
		seen[l.Name] = true
		out[i] = PlanLine{l.Name, l.Command}
	}
	return out, nil
}
