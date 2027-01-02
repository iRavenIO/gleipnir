// Command gleipnir is the one program of Gleipnir. The first argument chooses what it does.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/iRavenIO/gleipnir/internal/app"
	"github.com/iRavenIO/odin/pkg/version"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "members" {
		membersCommand(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == checkPlace {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
		status := checkMain(ctx, os.Args[2:])
		stop()
		os.Exit(status)
	}
	var command string
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	switch {
	case command == "version":
		fmt.Println(version.Release)
		return
	case command == "controller" || command == app.Migrate || command == app.NewListKey || slices.Contains(app.Services, command):
	default:
		fmt.Fprintln(os.Stderr, "usage: gleipnir api|follow|controller|migrate|new-list-key|members|check-place|version")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	var err error
	if command == "controller" {
		err = controllerCommand(ctx)
	} else {
		err = app.Run(ctx, command)
	}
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

func membersCommand(args []string) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	a := &administrator{env: os.Getenv, in: os.Stdin, out: os.Stdout, web: &http.Client{
		// The token goes to the address that was set, and nowhere else.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	err := a.run(ctx, args)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		fmt.Fprint(os.Stderr, membersUsage)
		os.Exit(2)
	default:
		fmt.Fprintln(os.Stderr, "gleipnir:", err)
		os.Exit(1)
	}
}
