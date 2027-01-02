package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/version"
)

const (
	usualRoom = 10
	mostRoom  = 1000
)

var nameForm = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// speaker is the command gleipnir controller. It runs in a cluster and speaks for it.
type speaker struct {
	env  func(string) string
	kube *kube.Client
	web  *http.Client
	out  io.Writer
	// name is that of this copy.
	name  string
	clock clock.Clock
}

func controllerCommand(ctx context.Context) error {
	k, err := kube.InPod(kube.AccountFiles, os.Getenv)
	if err != nil {
		return err
	}
	name, err := os.Hostname()
	if err != nil {
		return errors.New("this machine has no name")
	}
	s := &speaker{env: os.Getenv, kube: k, out: os.Stdout, name: name, clock: clock.System{}, web: &http.Client{Timeout: 30 * time.Second,
		// The key of the member goes to the address that was set, and nowhere else.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	return s.run(ctx)
}

// installationAt reads the address of an installation. Only an address of this machine may be without TLS.
func installationAt(raw string) (string, error) {
	base, err := url.Parse(raw)
	if err != nil || base.Host == "" {
		return "", errors.New("GLEIPNIR_URL is not an address")
	}
	if ip := net.ParseIP(base.Hostname()); base.Scheme != "https" && (base.Scheme != "http" || base.Hostname() != "localhost" && !ip.IsLoopback()) {
		return "", errors.New("GLEIPNIR_URL must begin with https://")
	}
	return strings.TrimSuffix(base.String(), "/"), nil
}

func (s *speaker) run(ctx context.Context) error {
	at, err := installationAt(s.env("GLEIPNIR_URL"))
	if err != nil {
		return err
	}
	space := s.env("GLEIPNIR_RUNS_NAMESPACE")
	if !nameForm.MatchString(space) {
		return errors.New("GLEIPNIR_RUNS_NAMESPACE is not the name of a namespace")
	}
	room := usualRoom
	if v := s.env("GLEIPNIR_ROOM"); v != "" {
		if room, err = strconv.Atoi(v); err != nil || room < 1 || room > mostRoom {
			return fmt.Errorf("GLEIPNIR_ROOM is not a number from 1 to %d", mostRoom)
		}
	}
	identity, err := os.ReadFile(s.env("GLEIPNIR_CORE_IDENTITY_FILE"))
	if err != nil {
		return errors.New("GLEIPNIR_CORE_IDENTITY_FILE cannot be read")
	}
	session, err := controller.OpenSession(ctx, s.kube, identity)
	if err != nil {
		return err
	}
	defer session.Close()
	pin := []string{session.Pin}
	joining := controller.Joining{Version: version.Release, CoreKeys: pin, Word: func() (string, error) {
		b, err := os.ReadFile(s.env("GLEIPNIR_JOIN_WORD_FILE"))
		if err != nil {
			return "", errors.New("this cluster has not joined, and GLEIPNIR_JOIN_WORD_FILE cannot be read")
		}
		return strings.TrimSpace(string(b)), nil
	}}
	lease := &controller.Lease{Kube: s.kube, Clock: s.clock, Namespace: s.kube.Namespace, Holder: s.name}
	return lease.Run(ctx, func(ctx context.Context) error {
		name := "system:serviceaccount:" + s.kube.Namespace + ":" + s.account()
		bulk := *s.web
		bulk.Timeout = 15 * time.Minute
		files := &controller.Files{Kube: s.kube, API: &controller.Installation{Address: at, HTTP: &bulk}, Base: session.Client,
			PublicKey: session.PublicKey, Name: name, Dir: s.env("GLEIPNIR_FILES_DIR"), Pause: 5 * time.Second}
		if err := files.Start(ctx); err != nil {
			return fmt.Errorf("GLEIPNIR_FILES_DIR: %w", err)
		}
		api := &controller.Installation{Address: at, HTTP: s.web}
		me, err := controller.Identify(ctx, s.kube, s.kube.Namespace, api, joining)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(s.out, "This cluster is the member %s. `kubectl get members.gleipnir.iraven.io` shows its fingerprint, for the administrator who confirms it.\n", me.ID)
		api.Key, files.API.Key = me.Key, me.Key
		c := &controller.Controller{Member: me.ID, API: api, Trust: me.Trust, Room: room, Home: s.kube.Namespace, Remember: me.Remember,
			Work: &controller.Work{Kube: s.kube, Clock: s.clock, Name: name, Files: files},
			Stores: func(ctx context.Context, round uint64) (placement.Stores, error) {
				return raftstore.Open(ctx, s.kube, s.clock, round, raftstore.Patience)
			},
			// The namespace of each owner comes with the owners. Until then there is one for all.
			Space:  func(string) string { return space },
			Spaces: func() []string { return []string{space} }}
		return c.Run(ctx)
	})
}

// account is the name of the account of this pod. The base writes down who made a run, and accepts only the true name.
func (s *speaker) account() string {
	if v := s.env("GLEIPNIR_ACCOUNT"); v != "" {
		return v
	}
	return "gleipnir-controller"
}
