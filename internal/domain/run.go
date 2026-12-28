package domain

import (
	"regexp"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
)

func init() {
	errs.Register("no_place", 503, "There is no place where a run could go yet.")
}

const (
	// KindCommand is a run of one command.
	KindCommand = "command"
	// LevelNormal is the level of an ordinary pod.
	LevelNormal = "normal"
	// ImageStandard is the name of the image that every place offers.
	ImageStandard = "standard"

	// DefaultTime is the time limit of a run that names none, in seconds, and MostTime the largest one.
	DefaultTime = 3600
	MostTime    = 86400

	// StoppedCause is the cause of a run that its owner stopped.
	StoppedCause = "The run was stopped by its owner."

	mostWords        = 1000
	mostCommandBytes = 128 << 10
)

var kinds = map[string]bool{KindCommand: true}
var levels = map[string]bool{LevelNormal: true}
var images = map[string]bool{ImageStandard: true}

// Limits are the bounds of a run.
type Limits struct {
	TimeSeconds int64 `json:"time_seconds"`
}

// Request is what a caller asks for. An empty Level or Place is chosen by the installation.
type Request struct {
	Kind    string   `json:"kind"`
	Level   string   `json:"level"`
	Image   string   `json:"image"`
	Command []string `json:"command"`
	Limits  Limits   `json:"limits"`
	Place   string   `json:"place"`
}

// Check returns the first field that is not allowed, or an empty string.
func (r Request) Check() string {
	switch {
	case !kinds[r.Kind]:
		return "kind"
	case r.Level != "" && !levels[r.Level]:
		return "level"
	case !images[r.Image]:
		return "image"
	case !commandAllowed(r.Command):
		return "command"
	case r.Limits.TimeSeconds < 1 || r.Limits.TimeSeconds > MostTime:
		return "limits.time_seconds"
	}
	return ""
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
	ID, Owner, Kind, Level, Image string
	Command                       []string
	Limits                        Limits
	Place                         string
	State                         State
	Cause                         *string
	CreatedAt                     int64
	EndedAt                       *int64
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
	Stream       string
	Data         []byte
	Bytes        int64
}
