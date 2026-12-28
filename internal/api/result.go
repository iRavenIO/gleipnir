package api

import (
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
)

type part struct {
	Name   string `json:"name,omitempty"`
	Bytes  int64  `json:"bytes"`
	SHA384 string `json:"sha384"`
}

type result struct {
	End     domain.State `json:"end"`
	Cause   *string      `json:"cause"`
	Patch   *part        `json:"patch"`
	Outputs []part       `json:"outputs"`
}

// kept finds a run that has ended and the parts of its result.
func (h *Handlers) kept(r *http.Request) (*domain.Run, []domain.ResultPart, error) {
	found, err := h.own(r, MayRead)
	if err != nil {
		return nil, nil, err
	}
	if !found.State.Ended() || found.EndedAt == nil {
		return nil, nil, errs.New("run_not_ended")
	}
	endedAt := found.EndedAt
	if found.Set != "" {
		// The files of a run of a set are those of the set and stay as long.
		set, err := h.Store.Set(r.Context(), found.Owner, found.Set)
		if err != nil {
			return nil, nil, err
		}
		if set == nil {
			return nil, nil, errors.New("api: the set of a run is not there")
		}
		endedAt = set.EndedAt
	}
	if h.removed(endedAt) {
		return nil, nil, errs.New("result_removed")
	}
	parts, err := h.Store.Result(r.Context(), found.ID)
	return found, parts, err
}

// removed tells whether files are gone that are kept for a while after this end. Before the end they are there.
func (h *Handlers) removed(endedAt *int64) bool {
	return endedAt != nil && h.Store.Clock.Now().UnixMilli()-*endedAt > domain.KeepFiles.Milliseconds()
}

func (h *Handlers) result(w http.ResponseWriter, r *http.Request) error {
	found, parts, err := h.kept(r)
	if err != nil {
		return err
	}
	out := result{End: found.State, Cause: found.Cause, Outputs: []part{}}
	for _, p := range parts {
		if p.Name == domain.PatchPart {
			out.Patch = &part{Bytes: p.Bytes, SHA384: p.SHA384}
			continue
		}
		out.Outputs = append(out.Outputs, part{p.Name, p.Bytes, p.SHA384})
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) resultPart(w http.ResponseWriter, r *http.Request) error {
	found, parts, err := h.kept(r)
	if err != nil {
		return err
	}
	p := domain.Named(parts, r.PathValue("path"))
	if p == nil {
		return errs.New("not_found")
	}
	return h.send(w, r, *found, *p)
}

// send answers with the bytes of a part of a result.
func (h *Handlers) send(w http.ResponseWriter, r *http.Request, of domain.Run, p domain.ResultPart) error {
	var body io.ReadCloser = http.NoBody
	if p.Bytes > 0 {
		var err error
		if body, err = h.Files.Get(r.Context(), files.Result(files.OfRun(of), p.Number)); err != nil {
			return away(err)
		}
	}
	defer func() { _ = body.Close() }()
	// The bytes were made by the program of the run, so no browser may show them as a page.
	set := w.Header().Set
	set("Content-Type", "application/octet-stream")
	set("Content-Disposition", "attachment")
	set("X-Content-Type-Options", "nosniff")
	set("Cache-Control", "private, no-store")
	set("Content-Length", strconv.FormatInt(p.Bytes, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, body); err != nil {
		panic(http.ErrAbortHandler) // the caller must see that it is not whole
	}
	return nil
}

// away is the answer when bytes that the tables name cannot be read.
func away(err error) error {
	var known *errs.Error
	if errors.As(err, &known) && !errs.Is(err, "not_found") {
		return err
	}
	return errs.New("store_unavailable", map[string]any{"store": "object"})
}
