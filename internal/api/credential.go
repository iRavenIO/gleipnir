package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/cred"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
)

func init() {
	errs.Register("scopes_refused", 403, "The run cannot have these scopes.")
	errs.Register("credential_unavailable", 503, "The credential of the run cannot be had now.")
	errs.Register("credential_ended", 409, "The credential of the run has ended and cannot be renewed.")
	errs.Register("keys_refused", 403, "The run cannot have these keys.")
	errs.Register("keys_unavailable", 503, "The keys of the run cannot be had now.")
	errs.Register("keys_ended", 409, "The run that gave the keys has ended, and the keys with it.")
}

// Credentials are those of the runs that reach the installation. *cred.Keeper is one.
type Credentials interface {
	// Begin makes the credential of a run that is about to be written.
	Begin(ctx context.Context, run, token string, scopes []string) (domain.SealedCredential, error)
	// BeginChild makes that of a run that the run parent starts with its own credential.
	BeginChild(ctx context.Context, run, parent, token string, scopes []string) (domain.SealedCredential, error)
	// Hand renews the credential of a run and gives it.
	Hand(ctx context.Context, run string) (cred.Credential, error)
	// End ends that of a run that was not written.
	End(ctx context.Context, run string)
	// SealKeys seals the values of the keys of a run that is about to be written.
	SealKeys(ctx context.Context, run string, values map[string]string) (string, error)
	// HandKeys gives the values of the keys of a run.
	HandKeys(ctx context.Context, run domain.Run) (map[string]string, error)
}

func refused(reason string) error {
	return errs.New("scopes_refused", map[string]any{"reason": reason})
}

// begin gives a new run its credential, or none if it has no scopes. Only the token of a user can stand behind one, or the credential
// of the run by that starts this one, and only the gateway of a cluster can add it to the calls of a program.
func (h *Handlers) begin(r *http.Request, run string, scopes []string, at store.Place, by *domain.Run) (*domain.SealedCredential, error) {
	if len(scopes) == 0 {
		return nil, nil
	}
	caller := credential.From(r.Context())
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	switch {
	case at.Kind != store.KindCluster || h.Credentials == nil:
		return nil, refused("no_cluster")
	case by != nil && !slices.Contains(by.Scopes, domain.IssueScope):
		return nil, refused("parent_may_not_issue")
	case slices.Contains(scopes, domain.IssueScope) && by != nil:
		return nil, refused("child_starts_no_run")
	case by == nil && caller.Kind != credential.User || !strings.EqualFold(scheme, "bearer"):
		return nil, refused("no_token_of_a_user")
	}
	var c domain.SealedCredential
	var err error
	if token = strings.TrimSpace(token); by != nil {
		c, err = h.Credentials.BeginChild(r.Context(), run, by.ID, token, scopes)
	} else {
		c, err = h.Credentials.Begin(r.Context(), run, token, scopes)
	}
	if err != nil {
		return nil, credentialFault(r.Context(), run, err, "scopes_refused")
	}
	return &c, nil
}

// mayGive tells whether the caller may give a run the keys of a create. A run that starts a run has no right of its own to a key: it
// passes on what it has.
func (h *Handlers) mayGive(r *http.Request, in domain.Request, by *domain.Run) error {
	if len(in.Keys) == 0 {
		return nil
	}
	if by == nil {
		if err := (authz.Rule{Permission: MayGiveKeys}).Decide(credential.From(r.Context())); err != nil {
			return err
		}
	}
	if len(in.Scopes) == 0 || h.Address == nil {
		return nil
	}
	// The gateway puts one thing into the calls to a host.
	if u, err := url.Parse(h.Address()); err == nil {
		if i := slices.IndexFunc(in.Keys, func(k domain.GivenKey) bool { return k.Host == strings.ToLower(u.Hostname()) }); i >= 0 {
			return httpx.Invalid("keys[" + strconv.Itoa(i) + "].host")
		}
	}
	return nil
}

// give seals the keys of a new run, or passes on those of the run by that starts it. Only the gateway of a cluster can add a key to the
// calls of a program.
func (h *Handlers) give(r *http.Request, run string, asked []domain.GivenKey, at store.Place, by *domain.Run) ([]domain.Key, string, error) {
	if len(asked) == 0 {
		return nil, "", nil
	}
	if at.Kind != store.KindCluster || h.Credentials == nil {
		return nil, "", errs.New("keys_refused", map[string]any{"reason": "no_cluster"})
	}
	if by != nil {
		keys, field := by.PassOn(asked)
		if field != "" {
			return nil, "", errs.New("wider_than_parent", map[string]any{"field": field})
		}
		return keys, "", nil
	}
	var keys []domain.Key
	values := map[string]string{}
	for _, k := range asked {
		keys, values[k.Name] = append(keys, k.Key), k.Value
	}
	sealed, err := h.Credentials.SealKeys(r.Context(), run, values)
	if err != nil {
		logx.Event(r.Context(), "run.keys_failed", logx.ID(run), logx.ErrorKind("keyservice"))
		return nil, "", errs.New("keys_unavailable")
	}
	return keys, sealed, nil
}

// credentialFault says why there is no credential. told is the code for a refusal of Heimdall.
func credentialFault(ctx context.Context, run string, err error, told string) error {
	var no *cred.Refused
	switch {
	case errors.Is(err, cred.ErrNoKey):
		return refused("no_key_of_the_service")
	case errors.As(err, &no):
		return errs.New(told, map[string]any{"reason": no.Code})
	}
	logx.Event(ctx, "run.credential_failed", logx.ID(run), logx.ErrorKind("heimdall"))
	return errs.New("credential_unavailable")
}

// reached is the address of the installation for a run that may reach it.
func (h *Handlers) reached(run domain.Run) string {
	if len(run.Scopes) == 0 || h.Address == nil {
		return ""
	}
	return h.Address()
}

// credential gives the credential of a run to the member that has it, until the program runs. The member sends it sealed to the
// gateway of the run and keeps it nowhere.
func (h *Handlers) credential(w http.ResponseWriter, r *http.Request) error {
	p, _, err := h.had(r)
	if err != nil {
		return err
	}
	run, err := h.Store.HeldRun(r.Context(), p)
	if err != nil {
		return memberFault(err)
	}
	switch {
	case len(run.Scopes) == 0 || h.Credentials == nil:
		return errs.New("not_found")
	case run.State == domain.Running || run.State == domain.Ending:
		return errs.New("run_started")
	}
	c, err := h.Credentials.Hand(r.Context(), run.ID)
	if err != nil {
		return credentialFault(r.Context(), run.ID, err, "credential_ended")
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, struct {
		Token   string `json:"token"`
		Seconds int64  `json:"expires_in"`
	}{c.Token, int64(time.Until(c.Ends) / time.Second)})
}

// keys gives the values of the keys of a run to the member that has it, until the program runs. The member keeps them nowhere.
func (h *Handlers) keys(w http.ResponseWriter, r *http.Request) error {
	p, _, err := h.had(r)
	if err != nil {
		return err
	}
	run, err := h.Store.HeldRun(r.Context(), p)
	if err != nil {
		return memberFault(err)
	}
	switch {
	case len(run.Keys) == 0 || h.Credentials == nil:
		return errs.New("not_found")
	case run.State == domain.Running || run.State == domain.Ending:
		return errs.New("run_started")
	}
	values, err := h.Credentials.HandKeys(r.Context(), run)
	var no *cred.Refused
	if errors.As(err, &no) {
		return errs.New("keys_ended")
	}
	if err != nil {
		logx.Event(r.Context(), "run.keys_failed", logx.ID(run.ID), logx.ErrorKind("keyservice"))
		return errs.New("keys_unavailable")
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, struct {
		Values map[string]string `json:"values"`
	}{values})
}
