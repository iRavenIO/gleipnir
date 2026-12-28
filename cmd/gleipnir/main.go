// Command gleipnir is the one program of Gleipnir. The first argument chooses what it does.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/iRavenIO/gleipnir/internal/app"
	"github.com/iRavenIO/odin/pkg/version"
)

func main() {
	var command string
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	switch {
	case command == "version":
		fmt.Println(version.Release)
		return
	case command == app.Migrate || slices.Contains(app.Services, command):
	default:
		fmt.Fprintln(os.Stderr, "usage: gleipnir api|follow|migrate|version")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	err := app.Run(ctx, command)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, app.ErrRefused):
		fmt.Fprintln(os.Stderr, "gleipnir:", err)
		os.Exit(version.ExitRefused)
	default:
		fmt.Fprintln(os.Stderr, "gleipnir:", err)
		os.Exit(1)
	}
}
