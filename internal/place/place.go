// Package place says what a place where runs happen must be able to do.
package place

import "context"

// The streams of a program's output.
const (
	Out = "stdout"
	Err = "stderr"
)

// Job is one command to run.
type Job struct {
	Run     string
	Command []string
	// Output takes a piece of the output. It never waits, and it does not keep b.
	Output func(stream string, b []byte)
}

// Exit is how a command ended. Signal is empty unless a signal ended it.
type Exit struct {
	Status int
	Signal string
}

// Work is a command that was started.
type Work interface {
	// Kill ends the command and everything it started. A repeat does nothing.
	Kill()
	// Wait returns once nothing of the command is left and all its output was given to Output.
	Wait() Exit
}

// Place is where runs happen.
type Place interface {
	// Start begins a command. Its error is told to the person who asked.
	Start(ctx context.Context, job Job) (Work, error)
}
