package domain

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/credential"
)

// MostReachTime is the longest time limit of a run that reaches the installation, in seconds. Its credential holds for an hour and is not
// renewed while the program runs.
const MostReachTime = 3300

// SealedCredential is the credential of a run as it is kept: sealed, with its end in milliseconds and the scopes that were asked for.
type SealedCredential struct {
	Sealed string
	Ends   int64
	Scopes []string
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
