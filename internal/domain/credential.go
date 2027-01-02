package domain

import (
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/credential"
)

// MostReachTime is the longest time limit of a run that reaches the installation, in seconds. Its credential holds for an hour and is not
// renewed while the program runs.
const MostReachTime = 3300

// IssueScope lets a run give credentials to the runs that it starts.
const IssueScope = "heimdall.run.issue"

// SealedCredential is the credential of a run as it is kept: sealed, with its end in milliseconds and the scopes that were asked for.
// Parent is the run that started this one, if a run did.
type SealedCredential struct {
	Sealed string
	Ends   int64
	Scopes []string
	Parent string
}

// Sealed is what a run is given when it is written: a credential if it has scopes, and the sealed values of its keys if it has any.
type Sealed struct {
	Credential *SealedCredential
	KeyValues  string
}

// covers tells whether a run with these scopes has this one too: by its name, or by the same scope without the one thing that it names.
func covers(has []string, scope string) bool {
	whole, _, _ := strings.Cut(scope, ":")
	return slices.Contains(has, scope) || slices.Contains(has, whole)
}

func scopesAllowed(scopes []string) bool {
	if len(scopes) > credential.MaxRunScopes {
		return false
	}
	for i, s := range scopes {
		if !credential.ValidRunScope(s) || slices.Contains(scopes[:i], s) {
			return false
		}
	}
	return true
}
