// Package place says what a place where runs happen must be able to do.
package place

import (
	"context"
	"io"
)

// The streams of a program's output.
const (
	Out = "stdout"
	Err = "stderr"
)

// Job is one command to run.
type Job struct {
	Run string
	// Image is the name of an image that the place offers.
	Image   string
	Command []string
	// Workspace opens the archive of the folder that the command works in. Without it the folder is empty. What it gives
	// must be read to its end before the command starts: an error can come last.
	Workspace func(ctx context.Context) (io.ReadCloser, error)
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
	// Collect gives the result of a command that ended: first the changes, under the name domain.PatchPart, then each of
	// the named outputs that is there. r holds size bytes and is valid until keep returns.
	Collect(ctx context.Context, outputs []string, keep func(name string, size int64, r io.ReadSeeker) error) error
	// Close gives back what the command used, its folder too. It comes last, after Wait.
	Close()
}

// Place is where runs happen.
type Place interface {
	// Start puts the folder in place and begins a command. Its error is told to the person who asked.
	Start(ctx context.Context, job Job) (Work, error)
}
