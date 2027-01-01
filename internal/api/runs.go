package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	}
	return err
}

// request reads the body of a create into in, and gives its idempotency key and the hash of what it asks for.
func request(r *http.Request, in any) (key, hash string, err error) {
	key = r.Header.Get("Idempotency-Key")
	if !domain.ValidKey(key) {
		return "", "", httpx.Invalid("Idempotency-Key")
	}
	if err := httpx.Decode(r, in, httpx.MaxBody); err != nil {
		return "", "", err
	}
	same, err := json.Marshal(in)
	sum := sha256.Sum256(same)
	return key, hex.EncodeToString(sum[:]), err
}

func (h *Handlers) create(w http.ResponseWriter, r *http.Request) error {
	owner, err := owner(r, MayCreate)
	if err != nil {
		return err
	}
	in := domain.Request{Limits: domain.Limits{TimeSeconds: domain.DefaultTime}}
	key, hash, err := request(r, &in)
	if err != nil {
		return err
	}
	if field := in.Check(); field != "" {
		return httpx.Invalid(field)
	}
	// A repeat gets its run also when the places have changed since.
	first, err := h.Store.ByKey(r.Context(), owner, key, hash)
	if err != nil {
		return fault(err)
	}
	if first == nil {
		at, err := h.where(r, in.Place)
		if errors.Is(err, store.ErrNoPlace) && in.Place != "" {
			return httpx.Invalid("place")
		}
		if err != nil {
			return fault(err)
		}
		level, err := h.level(r, in, at.Offer)
		if err != nil {
			return err
		}
		var bound []string
		if in.Place != "" {
			bound = []string{at.ID}
		}
		made, err := h.Store.Create(r.Context(), domain.Run{ID: ids.New("run"), Owner: owner, Kind: in.Kind, GivenLevel: level, Image: in.Image,
			Command: in.Command, Limits: in.Limits, Inputs: in.Inputs, Outputs: in.Outputs, Place: at.ID, Bound: bound}, key, hash)
		if err != nil {
			return fault(err)
		}
		first = &made
	}
	w.Header().Set("Location", "/gleipnir/v1/runs/"+first.ID)
	return httpx.JSON(w, http.StatusCreated, show(*first))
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

// own finds the run of the address, if it is the caller's.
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
	found, err := h.Store.Runs(r.Context(), owner, c.T, c.I, page.Limit+1)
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
	return httpx.JSON(w, http.StatusOK, struct {
		Runs []run   `json:"runs"`
		Next *string `json:"next_cursor"`
	}{out, more})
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
