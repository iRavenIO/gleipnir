package domain

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/link"
	"github.com/iRavenIO/odin/pkg/errs"
)

func init() {
	errs.Register("no_place", 503, "There is no place where a run could go yet.")
	errs.Register("wrong_position", 409, "This part does not begin where the last one ended.")
	errs.Register("inputs_closed", 409, "The run takes no more inputs.")
	errs.Register("run_not_ended", 409, "The run has not ended yet.")
	errs.Register("result_removed", 410, "The result was removed. It is kept for 30 days.")
}

const (
	// KindCommand is a run of one command.
	KindCommand = "command"
	// ImageStandard is the name of the image that every place offers.
	ImageStandard = "standard"

	// DefaultTime is the time limit of a run that names none, in seconds, and MostTime the largest one.
	DefaultTime = 3600
	MostTime    = 86400

	// StoppedCause is the cause of a run that its owner stopped.
	StoppedCause = "The run was stopped by its owner."

	// Workspace is the input that is the folder of the run.
	Workspace = "workspace"
	// PatchPart is the part of a result that holds the changes. No named output has this name.
	PatchPart = "patch"

	// MostFolder is how many bytes the files of a folder may have. An archive also has headers, so it may be larger.
	MostFolder  = 2 << 30
	mostArchive = 3 << 30
	// MostOutputs is how many bytes the named outputs of a run may have together.
	MostOutputs = 2 << 30

	mostWords        = 1000
	mostCommandBytes = 128 << 10
	mostOutputs      = 100
)

// KeepFiles is how long the files of an ended run are kept.
const KeepFiles = 30 * 24 * time.Hour

var kinds = map[string]bool{KindCommand: true}
var levels = map[string]bool{LevelNormal: true, LevelIsolated: true}

// Limits are the bounds of a run.
type Limits struct {
	TimeSeconds int64 `json:"time_seconds"`
}

// Upload declares the bytes of an input before they come.
type Upload struct {
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// Inputs are what a run waits for.
type Inputs struct {
	Workspace *Upload `json:"workspace,omitempty"`
}

// Request is what a caller asks for. An empty Level or Place is chosen by the installation.
type Request struct {
	Kind  string `json:"kind"`
	Level string `json:"level"`
	// LevelExact refuses a place that would serve the run at a lower level. It is left out of the hash of a request without it.
	LevelExact bool     `json:"level_exact,omitempty"`
	Image      string   `json:"image"`
	Command    []string `json:"command"`
	Limits     Limits   `json:"limits"`
	Place      string   `json:"place"`
	Inputs     Inputs   `json:"inputs"`
	Outputs    []string `json:"outputs"`
	// Origin is for a program that starts a run for a reason of its own. Such a create has no Idempotency-Key.
	Origin *Origin `json:"origin,omitempty"`
	// Scopes are what the program may do in the installation, for the user who starts the run.
	Scopes []string `json:"scopes,omitempty"`
	// Keys are for this run alone. Only a create has their values.
	Keys []GivenKey `json:"keys,omitempty"`
}

// Check returns the first field that is not allowed, or an empty string. It fills in what the keys leave out. child tells that another run
// makes the request.
func (r Request) Check(child bool) string {
	switch {
	case !kinds[r.Kind]:
		return "kind"
	case r.Level != "" && !levels[r.Level]:
		return "level"
	case !ImageAllowed(r.Image):
		return "image"
	case !commandAllowed(r.Command):
		return "command"
	case r.Limits.check() != "":
		return r.Limits.check()
	case !outputsAllowed(r.Outputs):
		return "outputs"
	case !scopesAllowed(r.Scopes):
		return "scopes"
	case len(r.Scopes) > 0 && r.Limits.TimeSeconds > MostReachTime:
		return "limits.time_seconds"
	}
	if field := checkKeys(r.Keys, child); field != "" {
		return field
	}
	if r.Origin != nil {
		if field := r.Origin.Check(); field != "" {
			return field
		}
	}
	return r.Inputs.check()
}

func (l Limits) check() string {
	if l.TimeSeconds < 1 || l.TimeSeconds > MostTime {
		return "limits.time_seconds"
	}
	return ""
}

func (i Inputs) check() string {
	if w := i.Workspace; w != nil {
		if w.Bytes < 1 || w.Bytes > mostArchive {
			return "inputs.workspace.bytes"
		}
		if !digestForm.MatchString(w.SHA256) {
			return "inputs.workspace.sha256"
		}
	}
	return ""
}

var digestForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

func outputsAllowed(names []string) bool {
	seen := map[string]bool{PatchPart: true}
	for _, n := range names {
		if seen[n] || !link.ValidPath(n) {
			return false
		}
		seen[n] = true
	}
	return len(names) <= mostOutputs
}

func commandAllowed(command []string) bool {
	if len(command) == 0 || len(command) > mostWords || command[0] == "" {
		return false
	}
	size := 0
	for _, w := range command {
		if strings.ContainsRune(w, 0) {
			return false
		}
		size += len(w)
	}
	return size <= mostCommandBytes
}

var keyForm = regexp.MustCompile(`^[!-~]{1,128}$`)

// ValidKey tells whether an Idempotency-Key has the form that every product takes.
func ValidKey(key string) bool { return keyForm.MatchString(key) }

// Run is one run.
type Run struct {
	ID, Owner, Kind, Image string
	GivenLevel
	// Parent is the run that started this one with its own credential, or empty.
	Parent string
	// Origin says for what a program started the run, or is nil.
	Origin *Origin
	// Scopes are what the program may do in the installation.
	Scopes []string
	// Keys are those that the gateway of the run puts into calls, without their values.
	Keys    []Key
	Command []string
	Limits  Limits
	Place   string
	// Bound are the members that it may go to. An empty list means any.
	Bound     []string
	Inputs    Inputs
	Outputs   []string
	State     State
	Cause     *string
	CreatedAt int64
	EndedAt   *int64
	// ExitStatus is that of the command, if it ended by itself.
	ExitStatus *int64
	// ContactAt is, for a lost run, the last moment at which its cluster can have heard from the leader.
	ContactAt *int64
	// Late is how a lost run ended after all, when its cluster came back and told it.
	Late *LateEnd
}

// LateEnd is an end that came after the clusters had given up the run.
type LateEnd struct {
	State      State  `json:"state"`
	Cause      string `json:"cause"`
	ExitStatus *int64 `json:"exit_status,omitempty"`
	At         int64  `json:"at"`
}

// The types of an event.
const (
	EventState  = "state"
	EventOutput = "output"
	EventGap    = "gap"
)

// Event is one thing that happened in a run. Position numbers them from 1.
type Event struct {
	Position, At int64
	Type         string
	State        State
	Cause        *string
	// Given is the level of the run, in its first event.
	Given  *GivenLevel
	Stream string
	// Block says that Data is output behind the first of the run. It becomes a gap when the files of the run are removed.
	Block bool
	Data  []byte
	// Bytes is how many bytes were left out, for a gap.
	Bytes int64
	// Upto is how many bytes of stdout and of stderr a run on a cluster had written with this event.
	Upto [2]int64
}

// Log is what the database knows of the events of a run: the changes of its state, a gap at the end of its output if there is one,
// and the number under which its output is kept. A mark with the position 0 stands behind all output.
type Log struct {
	Marks  []Event
	Number PlaceNumber
	// Doubt is the last output, if nobody knows whether the object store took it.
	Doubt *Doubt
	// Unmoved says that output of an older release is not in the object store yet.
	Unmoved bool
}

// Doubt is output that was sent to the object store without an answer. Its events keep their positions, whether it is there or not.
type Doubt struct {
	First  int64 `json:"first"`
	Events int64 `json:"events"`
	Bytes  int64 `json:"bytes"`
}

// Gap stands in for the event at a position if the output is not there. Together the gaps have all its bytes.
func (d Doubt) Gap(position, at int64) Event {
	e := Event{Position: position, At: at, Type: EventGap, Bytes: 1}
	if position == d.First {
		e.Bytes = d.Bytes - d.Events + 1
	}
	return e
}

// InputPart is one part of an input that arrived. Object is where its bytes lie.
type InputPart struct {
	Position, Bytes int64
	SHA256, Object  string
	// At is when it arrived.
	At int64
}

// NotArrived is the cause of what ended because its folder did not come.
func NotArrived(have, declared int64) string {
	return fmt.Sprintf("The folder did not arrive in time: %d of %d bytes came.", have, declared)
}

// Named finds a named output, or nil.
func Named(parts []ResultPart, name string) *ResultPart {
	for i, p := range parts {
		if p.Name == name {
			return &parts[i]
		}
	}
	return nil
}

// ResultPart is the patch or a named output of a run. Number is its place in the object store.
type ResultPart struct {
	Number int
	Name   string
	Bytes  int64
	SHA384 string
}
