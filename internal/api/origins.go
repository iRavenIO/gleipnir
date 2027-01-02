package api

import (
	"net/http"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
)

// product gives the name of the program whose key makes the call. The program never says it.
func (h *Handlers) product(r *http.Request) (string, error) {
	if c := credential.From(r.Context()); c.Kind == credential.Key && c.Client != "" {
		if name := h.Settings.Map(Origins)[c.Client]; name != "" {
			return name, nil
		}
	}
	return "", errs.New("origin_not_allowed")
}

// originOf gives an origin of the caller by its id.
func (h *Handlers) originOf(r *http.Request, id, field string) (domain.Origin, error) {
	o := domain.Origin{ID: id}
	if o.Check() != "" {
		return o, httpx.Invalid(field)
	}
	var err error
	o.Product, err = h.product(r)
	return o, err
}

// begins names the program in the origin of a create, and refuses one that can begin no run.
func (h *Handlers) begins(r *http.Request, o *domain.Origin) error {
	name, err := h.product(r)
	if err != nil {
		return err
	}
	o.Product = name
	return o.MayBegin(h.Store.Clock.Now())
}

// closeOrigin makes sure that no create that was sent earlier can still begin a run.
func (h *Handlers) closeOrigin(w http.ResponseWriter, r *http.Request) error {
	if _, err := owner(r, MayCreate); err != nil {
		return err
	}
	o, err := h.originOf(r, r.PathValue("id"), "id")
	if err != nil {
		return err
	}
	if err := o.NotEarly(h.Store.Clock.Now()); err != nil {
		return err
	}
	there, err := h.Store.CloseOrigin(r.Context(), o)
	if err != nil {
		return err
	}
	if there != nil {
		return httpx.JSON(w, http.StatusOK, map[string]run{"run": show(*there)})
	}
	return httpx.JSON(w, http.StatusOK, map[string]bool{"closed": true})
}

// listOrigin gives the run of one origin, or none.
func (h *Handlers) listOrigin(w http.ResponseWriter, r *http.Request, id string) error {
	o, err := h.originOf(r, id, "origin")
	if err != nil {
		return err
	}
	there, _, err := h.Store.ByOrigin(r.Context(), o)
	if err != nil {
		return err
	}
	out := []run{}
	if there != nil {
		out = append(out, show(*there))
	}
	return listed(w, out, nil)
}

func listed(w http.ResponseWriter, out []run, more *string) error {
	return httpx.JSON(w, http.StatusOK, struct {
		Runs []run   `json:"runs"`
		Next *string `json:"next_cursor"`
	}{out, more})
}
