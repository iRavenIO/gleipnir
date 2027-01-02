package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

func fault(err error) error {
	switch {
	case errors.Is(err, store.ErrOtherRequest):
		return errs.New("idempotency_conflict")
	case errors.Is(err, store.ErrNoPlace):
		return errs.New("no_place")
	case errors.Is(err, store.ErrParentOver):
		return errs.New("parent_ended")
	case errors.Is(err, store.ErrOriginClosed):
		return errs.New("origin_closed")
	}
	return err
}

// request reads the body of a create into in, and gives its idempotency key and the hash of what it asks for. A create with an
// origin has no key. child tells that another run makes the create.
func request(r *http.Request, in *domain.Request, child bool) (key, hash string, err error) {
	key = r.Header.Get("Idempotency-Key")
	if key != "" && !domain.ValidKey(key) {
		return "", "", httpx.Invalid("Idempotency-Key")
	}
	if err := httpx.Decode(r, in, httpx.MaxBody); err != nil {
		return "", "", err
	}
	if (key == "") != (in.Origin != nil) {
		return "", "", httpx.Invalid("Idempotency-Key")
	}
	asks := *in
	if asks.Limits.TimeSeconds == noTime && !child {
		asks.Limits.TimeSeconds = domain.DefaultTime
	}
	same, err := json.Marshal(asks)
	sum := sha256.Sum256(same)
	return key, hex.EncodeToString(sum[:]), err
}

func (h *Handlers) create(w http.ResponseWriter, r *http.Request) error {
	owner, err := owner(r, MayCreate)
	if err != nil {
		return err
	}
	in := domain.Request{Limits: domain.Limits{TimeSeconds: noTime}}
	by, err := h.starter(r, owner)
	if err != nil {
		return err
	}
	key, hash, err := request(r, &in, by != nil)
	if err != nil {
		return err
	}
	var parent string
	var left int64
	if by != nil {
		// Each run has keys of its own, so that it never meets those of its owner or of another run.
		parent, key = by.ID, by.ID+" "+key
		if left, err = h.left(r, *by); err != nil {
			return err
		}
		if in.Limits.TimeSeconds == noTime {
			in.Limits.TimeSeconds = min(domain.DefaultTime, left)
		}
	}
	if in.Limits.TimeSeconds == noTime {
		in.Limits.TimeSeconds = domain.DefaultTime
		if len(in.Scopes) > 0 {
			in.Limits.TimeSeconds = domain.MostReachTime
		}
	}
	if field := in.Check(by != nil); field != "" {
		return httpx.Invalid(field)
	}
	if err := h.mayGive(r, in, by); err != nil {
		return err
	}
	// A repeat gets its run also when the places have changed since.
	var first *domain.Run
	status := http.StatusCreated
	if in.Origin != nil {
		if err := h.begins(r, in.Origin); err != nil {
			return err
		}
		var closed bool
		if first, closed, err = h.Store.ByOrigin(r.Context(), *in.Origin); closed {
			err = store.ErrOriginClosed
		}
		if first != nil {
			status = http.StatusOK
		}
	} else {
		first, err = h.Store.ByKey(r.Context(), owner, key, hash)
	}
	if err != nil {
		return fault(err)
	}
	if first == nil {
		at, err := h.where(r, in.Place, in.Image)
		if errors.Is(err, store.ErrNoPlace) && in.Place != "" {
			return httpx.Invalid("place")
		}
		if err != nil {
			return fault(err)
		}
		if by != nil && in.Level == "" {
			in.Level = by.Asked
		}
		level, err := h.level(r, in, at.Offer)
		if err != nil {
			return err
		}
		if by != nil {
			if field := by.Wider(level.Level, in.Limits.TimeSeconds, left, in.Scopes); field != "" {
				return errs.New("wider_than_parent", map[string]any{"field": field})
			}
		}
		var bound []string
		if in.Place != "" {
			bound = []string{at.ID}
		}
		id := ids.New("run")
		keys, values, err := h.give(r, id, in.Keys, at, by)
		if err != nil {
			return err
		}
		has, err := h.begin(r, id, in.Scopes, at, by)
		if err != nil {
			return err
		}
		run := domain.Run{ID: id, Origin: in.Origin, Owner: owner, Kind: in.Kind, Parent: parent, GivenLevel: level, Image: in.Image,
			Command: in.Command, Limits: in.Limits, Inputs: in.Inputs, Outputs: in.Outputs, Place: at.ID, Bound: bound, Scopes: in.Scopes, Keys: keys}
		made, err := h.Ledger.Lowered(r.Context(), run, func() (domain.Run, error) {
			made, err := h.Store.Create(r.Context(), run, key, hash, domain.Sealed{Credential: has, KeyValues: values})
			if err != nil {
				return made, fault(err)
			}
			return made, nil
		})
		if has != nil && (err != nil || made.ID != id) {
			// Another create with the same key was first. A store that did not answer may still have the run: then its credential is
			// gone, and the run ends with that cause.
			h.Credentials.End(context.WithoutCancel(r.Context()), id)
		}
		if err != nil {
			return err
		}
		if first = &made; in.Origin != nil && made.ID != id {
			status = http.StatusOK
		}
	}
	w.Header().Set("Location", "/gleipnir/v1/runs/"+first.ID)
	return httpx.JSON(w, status, show(*first))
}

// noTime stands for the time limit of a run that names none. No limit is as small.
const noTime = math.MinInt64

// starter gives the run that makes the call with its own credential, or nil for every other caller.
func (h *Handlers) starter(r *http.Request, owner string) (*domain.Run, error) {
	c := credential.From(r.Context())
	if c.Kind != credential.Run {
		return nil, nil
	}
	by, err := h.Store.Run(r.Context(), owner, c.Run.ID)
	switch {
	case err != nil:
		return nil, err
	case by == nil:
		return nil, errs.New("forbidden")
	case by.Parent != "":
		return nil, errs.New("run_depth")
	}
	return by, nil
}

// left is how many seconds the run has before its limit.
func (h *Handlers) left(r *http.Request, by domain.Run) (int64, error) {
	l, err := h.Store.Log(r.Context(), by.ID)
	if err != nil {
		return 0, err
	}
	left := by.Left(l.Marks, h.Store.Clock.Now().UnixMilli())
	if left < 1 {
		return 0, errs.New("parent_ended")
	}
	return left, nil
}

// level gives a new run the level that it asks for, or that of the settings.
func (h *Handlers) level(r *http.Request, in domain.Request, at domain.Offer) (domain.GivenLevel, error) {
	asked := in.Level
	if asked == "" {
		asked = h.Settings.Text(DefaultLevel)
	}
	if !domain.MayAsk(h.Settings.Map(RunLevels), credential.From(r.Context()).Groups, asked) {
		return domain.GivenLevel{}, errs.New("level_not_allowed", map[string]any{"level": asked})
	}
	given, ok := at.Give(asked, in.LevelExact)
	if !ok {
		return given, errs.New("level_unavailable", map[string]any{"level": asked})
	}
	return given, nil
}

// own finds the run of the address, if it is the caller's. A run reaches itself and the runs that it started.
func (h *Handlers) own(r *http.Request, permission string) (*domain.Run, error) {
	owner, err := owner(r, permission)
	if err != nil {
		return nil, err
	}
	id := r.PathValue("id")
	if !ids.Valid(id, "run") {
		return nil, errs.New("not_found")
	}
	found, err := h.Store.Run(r.Context(), owner, id)
	if c := credential.From(r.Context()); found != nil && c.Kind == credential.Run && found.ID != c.Run.ID && found.Parent != c.Run.ID {
		found = nil
	}
	if err == nil && found == nil {
		err = errs.New("not_found")
	}
	return found, err
}

func (h *Handlers) read(w http.ResponseWriter, r *http.Request) error {
	found, err := h.own(r, MayRead)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, show(*found))
}

type cursor struct {
	T int64  `json:"t"`
	I string `json:"i"`
}

func (h *Handlers) list(w http.ResponseWriter, r *http.Request) error {
	owner, err := owner(r, MayRead)
	if err != nil {
		return err
	}
	if r.URL.Query().Has("origin") {
		return h.listOrigin(w, r, r.URL.Query().Get("origin"))
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	var c cursor
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &c); err != nil {
			return err
		}
		if !ids.Valid(c.I, "run") {
			return httpx.Invalid("cursor")
		}
	}
	parent := r.URL.Query().Get("parent")
	if parent != "" && !ids.Valid(parent, "run") {
		return httpx.Invalid("parent")
	}
	// A run sees only the runs that it started.
	if by := credential.From(r.Context()); by.Kind == credential.Run {
		if parent != "" && parent != by.Run.ID {
			return httpx.Invalid("parent")
		}
		parent = by.Run.ID
	}
	found, err := h.Store.Runs(r.Context(), owner, parent, c.T, c.I, page.Limit+1)
	if err != nil {
		return err
	}
	var more *string
	if len(found) > page.Limit {
		found = found[:page.Limit]
		last := found[len(found)-1]
		s := httpx.EncodeCursor(cursor{last.CreatedAt, last.ID})
		more = &s
	}
	out := make([]run, len(found))
	for i, v := range found {
		out[i] = show(v)
	}
	return listed(w, out, more)
}

func (h *Handlers) stop(w http.ResponseWriter, r *http.Request) error {
	found, err := h.own(r, MayControl)
	if err != nil {
		return err
	}
	if err := h.Store.AskStop(r.Context(), *found, domain.StoppedCause); err != nil {
		return err
	}
	if found, err = h.own(r, MayControl); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, show(*found))
}

// pageBytes is about how much output one page of events holds.
const pageBytes = 8 << 20

func (h *Handlers) events(w http.ResponseWriter, r *http.Request) error {
	found, err := h.own(r, MayRead)
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	var after int64
	if s := r.URL.Query().Get("after"); s != "" {
		if after, err = strconv.ParseInt(s, 10, 64); err != nil || after < 0 {
			return httpx.Invalid("after")
		}
	}
	l, err := h.Store.Log(r.Context(), found.ID)
	if err != nil {
		return err
	}
	if l.Unmoved {
		return errs.New("store_unavailable", map[string]any{"store": "object"})
	}
	list, err := files.Events(r.Context(), h.Files, *found, l, after, page.Limit, pageBytes)
	if err != nil {
		return away(err)
	}
	out := []event{}
	for _, e := range list {
		out = append(out, event{Position: e.Position, At: moment(e.At), Type: e.Type, State: e.State, Cause: e.Cause, Stream: e.Stream, Data: e.Data, Bytes: e.Bytes, givenLevel: showLevel(e.Given)})
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, map[string]any{"events": out})
}
