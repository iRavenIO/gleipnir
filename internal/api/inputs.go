package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

// mostPart is the largest part of an input, which has at most mostParts. The object store takes a part in one piece, so no
// copy lies in memory.
const (
	mostPart  = 16 << 20
	mostParts = 10000
)

type input struct {
	Bytes    int64 `json:"bytes"`
	Declared int64 `json:"declared_bytes"`
}

// taker is a run or a set that declared a folder.
type taker struct {
	id       string
	declared *domain.Upload
	// open says that it still takes inputs.
	open bool
}

func (h *Handlers) runTaker(r *http.Request, permission string) (taker, error) {
	found, err := h.own(r, permission)
	if err != nil {
		return taker{}, err
	}
	return declared(r, taker{found.ID, found.Inputs.Workspace, domain.TakesInputs(found.State)})
}

func (h *Handlers) setTaker(r *http.Request, permission string) (taker, error) {
	found, err := h.ownSet(r, permission)
	if err != nil {
		return taker{}, err
	}
	return declared(r, taker{found.ID, found.Inputs.Workspace, found.State == domain.SetPlanning})
}

// declared refuses an input that was not declared.
func declared(r *http.Request, t taker) (taker, error) {
	if r.PathValue("input") != domain.Workspace || t.declared == nil {
		return taker{}, errs.New("not_found")
	}
	return t, nil
}

func (h *Handlers) input(w http.ResponseWriter, r *http.Request) error {
	t, err := h.runTaker(r, MayRead)
	if err != nil {
		return err
	}
	return h.arrived(w, r, t)
}

func (h *Handlers) setInput(w http.ResponseWriter, r *http.Request) error {
	t, err := h.setTaker(r, MayRead)
	if err != nil {
		return err
	}
	return h.arrived(w, r, t)
}

func (h *Handlers) put(w http.ResponseWriter, r *http.Request) error {
	t, err := h.runTaker(r, MayCreate)
	if err != nil {
		return err
	}
	return h.take(w, r, t)
}

func (h *Handlers) putSet(w http.ResponseWriter, r *http.Request) error {
	t, err := h.setTaker(r, MayCreate)
	if err != nil {
		return err
	}
	return h.take(w, r, t)
}

func (h *Handlers) arrived(w http.ResponseWriter, r *http.Request, t taker) error {
	parts, err := h.Store.Parts(r.Context(), t.id, domain.Workspace)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, input{Bytes: end(parts), Declared: t.declared.Bytes})
}

func end(parts []domain.InputPart) int64 {
	if len(parts) == 0 {
		return 0
	}
	last := parts[len(parts)-1]
	return last.Position + last.Bytes
}

// take takes one part.
func (h *Handlers) take(w http.ResponseWriter, r *http.Request, t taker) error {
	position, err := strconv.ParseInt(r.URL.Query().Get("position"), 10, 64)
	if err != nil || position < 0 {
		return httpx.Invalid("position")
	}
	size := r.ContentLength
	if size < 1 || size > mostPart || size > t.declared.Bytes-position {
		return httpx.Invalid("Content-Length")
	}
	parts, err := h.Store.Parts(r.Context(), t.id, domain.Workspace)
	if err != nil {
		return err
	}
	if have := end(parts); position != have {
		// A repeat is harmless, also when the run has gone on since.
		return h.repeat(w, r, t, parts, position)
	}
	if !t.open {
		return errs.New("inputs_closed")
	}
	if len(parts) == mostParts {
		return httpx.Invalid("position")
	}
	sum := sha256.New()
	p := domain.InputPart{Position: position, Bytes: size,
		Object: files.Input(files.Of(t.id), domain.Workspace) + strconv.FormatInt(position, 10) + "-" + ids.New("prt")}
	if err := h.Files.Put(r.Context(), p.Object, io.TeeReader(r.Body, sum), size); err != nil {
		return err
	}
	p.SHA256 = hex.EncodeToString(sum.Sum(nil))
	there, err := h.Store.AddPart(r.Context(), t.id, domain.Workspace, p)
	if err != nil {
		return err // it may be there all the same, so its bytes stay
	}
	if !there {
		_ = h.Files.Delete(context.WithoutCancel(r.Context()), p.Object)
		return h.other(w, r, t, p)
	}
	return h.arrived(w, r, t)
}

// repeat answers a part that is there already, or one that does not follow the last one.
func (h *Handlers) repeat(w http.ResponseWriter, r *http.Request, t taker, parts []domain.InputPart, position int64) error {
	for _, p := range parts {
		if p.Position != position || p.Bytes != r.ContentLength {
			continue
		}
		sum := sha256.New()
		if _, err := io.Copy(sum, r.Body); err != nil {
			return errs.New("invalid_request")
		}
		if hex.EncodeToString(sum.Sum(nil)) == p.SHA256 {
			return h.arrived(w, r, t)
		}
	}
	return errs.New("wrong_position", map[string]any{"bytes": end(parts)})
}

// other answers a part that was not taken: the same part came by another request meanwhile, another one did, or the run
// went on.
func (h *Handlers) other(w http.ResponseWriter, r *http.Request, t taker, sent domain.InputPart) error {
	parts, err := h.Store.Parts(r.Context(), t.id, domain.Workspace)
	if err != nil {
		return err
	}
	if end(parts) == sent.Position {
		return errs.New("inputs_closed")
	}
	for _, p := range parts {
		if p.Position == sent.Position && p.Bytes == sent.Bytes && p.SHA256 == sent.SHA256 {
			return h.arrived(w, r, t)
		}
	}
	return errs.New("wrong_position", map[string]any{"bytes": end(parts)})
}
