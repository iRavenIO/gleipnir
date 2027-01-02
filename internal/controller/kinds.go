// Package controller is the part of Gleipnir that runs in a cluster. It makes the runs of the base from the placements of the cluster.
package controller

import (
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
)

const (
	group   = "gleipnir.iraven.io"
	version = "v1alpha1"
	// numberNote is the annotation of a run of the base that has the number of its placement.
	numberNote = group + "/placement"

	baseGroup = "aviary.iraven.io"
)

// The kinds of objects that the controller works with.
var (
	Assignments = kube.Kind{Group: group, Version: version, Plural: "assignments"}
	Members     = kube.Kind{Group: group, Version: version, Plural: "members"}
	// Runs and Policies are those of the base.
	Runs     = kube.Kind{Group: baseGroup, Version: "v1alpha1", Plural: "runs"}
	Policies = kube.Kind{Group: baseGroup, Version: "v1alpha1", Plural: "clusterpolicies"}
	accesses = kube.Kind{Group: baseGroup, Version: "v1alpha1", Plural: "runaccesses"}
)

// State is how far an assignment is.
type State string

const (
	// Accepted: the run is given to this cluster, and its program has not begun.
	Accepted State = "accepted"
	Started  State = "started"
	Ended    State = "ended"
	// Reported: the installation knows the end.
	Reported State = "reported"
)

// Assignment is one placement of a run on this cluster, with all that the run needs. It is an object, so that the controller goes on with it
// after a restart.
type Assignment struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Meta       kube.Meta       `json:"metadata"`
	Spec       AssignmentSpec  `json:"spec"`
	Status     AssignmentState `json:"status,omitzero"`
}

type AssignmentSpec struct {
	Run string `json:"run"`
	// Number is that of the placement, such as 2.17.
	Number      string   `json:"number"`
	Level       string   `json:"level"`
	Image       string   `json:"image"`
	Command     []string `json:"command"`
	TimeSeconds int64    `json:"timeSeconds"`
	// Folder is the archive that fills the folder of the run, and Outputs are the files of it that belong to the result.
	Folder  *Folder  `json:"folder,omitempty"`
	Outputs []string `json:"outputs,omitempty"`
	// Installation is the address of the installation, for a run whose program may call it.
	Installation string `json:"installation,omitempty"`
	// Keys are those that the gateway of the run puts into calls. Their values are never in an object of the cluster.
	Keys []domain.Key `json:"keys,omitempty"`
	// MakeBefore is when it is too late to make the run: the installation counts on that when it calls a silent run lost.
	MakeBefore time.Time `json:"makeBefore"`
	// Stop is the cause for which the run is to end. It is the only field that changes, and only once.
	Stop string `json:"stop,omitempty"`
}

// Folder is a tar archive at the installation, and the sizes of the pieces in which it is fetched.
type Folder struct {
	SHA256 string  `json:"sha256"`
	Pieces []int64 `json:"pieces"`
}

type AssignmentState struct {
	State State `json:"state,omitempty"`
	// Object is the uid of the run of the base, and RunID the id that the base gave it.
	Object string `json:"object,omitempty"`
	RunID  string `json:"runID,omitempty"`
	// Ending is the cause, once the controller itself ends the run.
	Ending    string     `json:"ending,omitempty"`
	StartedAt *time.Time `json:"startedAt,omitempty"`
	EndedAt   *time.Time `json:"endedAt,omitempty"`
	End       *End       `json:"end,omitempty"`
}

// End is the end of a run, in the words of Gleipnir.
type End struct {
	State      domain.State `json:"state"`
	Cause      string       `json:"cause"`
	ExitStatus *int64       `json:"exitStatus,omitempty"`
}

// NameOf is the name of both objects of a run. It follows from the id alone, so a run cannot get two.
func NameOf(run string) string { return strings.ReplaceAll(strings.ToLower(run), "_", "-") }

// NewAssignment gives the object of a placement.
func NewAssignment(namespace string, s AssignmentSpec) Assignment {
	return Assignment{APIVersion: group + "/" + version, Kind: "Assignment", Meta: kube.Meta{Name: NameOf(s.Run), Namespace: namespace}, Spec: s}
}

// baseRun is what the controller writes and reads of a run of the base.
type baseRun struct {
	APIVersion string       `json:"apiVersion"`
	Kind       string       `json:"kind"`
	Meta       kube.Meta    `json:"metadata"`
	Spec       baseSpec     `json:"spec"`
	Status     baseRunState `json:"status,omitzero"`
}

type baseSpec struct {
	CreatedBy string `json:"createdBy"`
	// RequestDigest stands for all other fields. The base signs it with the keys of the run, and so the controller sees that it seals a
	// credential to the run that it made.
	RequestDigest string         `json:"requestDigest,omitempty"`
	Program       baseProgram    `json:"program"`
	Interaction   string         `json:"interaction"`
	Life          string         `json:"life"`
	Level         string         `json:"level"`
	Image         string         `json:"image"`
	Settings      map[string]any `json:"settings,omitempty"`
	Inputs        *baseInputs    `json:"inputs,omitempty"`
	Secrets       []baseSecret   `json:"secrets,omitempty"`
	Results       *baseResults   `json:"results,omitempty"`
	Stop          bool           `json:"stop,omitempty"`
}

type baseInputs struct {
	Files *BaseFolder `json:"files,omitempty"`
}

// BaseFolder is the archive that the base waits for before it starts the program.
type BaseFolder struct {
	Kind   string `json:"kind"`
	Bytes  int64  `json:"bytes"`
	Digest string `json:"digest"`
}

type baseResults struct {
	Changes bool     `json:"changes"`
	Outputs []string `json:"outputs,omitempty"`
}

type baseProgram struct {
	Kind string   `json:"kind"`
	Argv []string `json:"argv"`
}

type baseRunState struct {
	ID        string     `json:"id"`
	State     string     `json:"state"`
	StartedAt *time.Time `json:"startedAt"`
	Image     struct {
		Name string `json:"name"`
	} `json:"image"`
	End *struct {
		Reason     string `json:"reason"`
		ExitStatus *int64 `json:"exitStatus"`
		Signal     string `json:"signal"`
	} `json:"end"`
	Failure *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"failure"`
}

// baseCommand is the kind of program that is a command, and the word of the policy for the images of one.
const baseCommand = "command"

type basePolicy struct {
	Spec struct {
		Levels []struct {
			Name string `json:"name"`
		} `json:"levels"`
		Images []struct {
			Name string   `json:"name"`
			For  []string `json:"for"`
		} `json:"images"`
	} `json:"spec"`
	Status struct {
		// Levels are those that the base found to work, and MaxRuns is how many runs it lets live at once. One more is refused and does not wait.
		Levels []string `json:"levels"`
		// Fingerprint stands for the keys with which the core of the base seals.
		Fingerprint string `json:"coreFingerprint"`
		MaxRuns     int    `json:"maxRuns"`
	} `json:"status"`
}
