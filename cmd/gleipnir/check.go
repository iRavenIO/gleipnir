package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/controller/check"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/odin/pkg/clock"
)

const checkPlace = "check-place"

const checkUsage = `usage: gleipnir check-place [--before-install] [--kubeconfig <file>] [--context <name>]
           [--namespace <of Gleipnir>] [--account <of the controller>] [--image <of Aviary's system>] [--json]
`

// errNotReady says that no run would be sent to the cluster.
var errNotReady = errors.New("this cluster is not ready for runs")

// checkCommand looks at a cluster as its administrator.
func checkCommand(ctx context.Context, args []string, env func(string) string, out io.Writer) error {
	f := flag.NewFlagSet(checkPlace, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	before := f.Bool("before-install", false, "")
	file := f.String("kubeconfig", "", "")
	name := f.String("context", "", "")
	home := f.String("namespace", "gleipnir", "")
	account := f.String("account", usualAccount, "")
	image := f.String("image", "", "")
	raw := f.Bool("json", false, "")
	if f.Parse(args) != nil || f.NArg() > 0 {
		return errUsage
	}
	if *file == "" {
		if all := filepath.SplitList(env("KUBECONFIG")); len(all) > 0 {
			*file = all[0]
		} else {
			*file = filepath.Join(env("HOME"), ".kube", "config")
		}
	}
	admin, err := kube.FromFile(*file, *name)
	if err != nil {
		return err
	}
	self := *admin
	self.Namespace, self.As = *home, "system:serviceaccount:"+*home+":"+*account
	c := check.Checker{Admin: admin, Owners: &owners.Owners{Kube: &self, Self: *account, Clock: clock.System{}}, Space: check.SpaceOfCommand,
		Clock: clock.System{}, Levels: controller.Levels(), Before: *before, Image: *image, Pause: time.Second}
	if !*raw {
		_, _ = fmt.Fprintln(out, "This takes up to ten minutes. It makes two namespaces and removes them.")
	}
	return shown(c.Run(ctx), *raw, out)
}

// shown prints what was found, and gives an error when the place is refused.
func shown(r place.Check, raw bool, out io.Writer) error {
	if raw {
		e := json.NewEncoder(out)
		e.SetIndent("", "  ")
		if err := e.Encode(r); err != nil {
			return err
		}
	} else {
		missing, not := 0, 0
		for _, l := range r.Lines {
			is := string(l.State)
			switch {
			case l.State == place.Missing:
				missing++
			case l.State == place.NotChecked:
				not++
			case l.Warning:
				is = "ok, but"
			}
			_, _ = fmt.Fprintf(out, "%-12s %-24s %s\n", is, l.Name, l.Say)
		}
		switch {
		case missing > 0:
			_, _ = fmt.Fprintf(out, "\nMissing: %d. Not checked: %d.\n", missing, not)
		case not > 0:
			_, _ = fmt.Fprintf(out, "\nNothing is missing in what was checked. Not checked: %d.\n", not)
		default:
			_, _ = fmt.Fprintln(out, "\nNothing is missing.")
		}
	}
	if r.Refused() != nil {
		return errNotReady
	}
	return nil
}

// theCheck is how the controller looks at its own cluster.
func (s *speaker) theCheck(all *owners.Owners) func(context.Context) place.Check {
	return func(ctx context.Context) place.Check {
		c := check.Checker{Owners: all, Space: check.SpaceOfController, Clock: s.clock, Levels: controller.Levels(), Pause: time.Second}
		return c.Run(ctx)
	}
}

func checkMain(ctx context.Context, args []string) int {
	switch err := checkCommand(ctx, args, os.Getenv, os.Stdout); {
	case errors.Is(err, errUsage):
		_, _ = fmt.Fprint(os.Stderr, checkUsage)
		return 2
	case err != nil:
		_, _ = fmt.Fprintln(os.Stderr, "gleipnir:", err)
		return 1
	}
	return 0
}
