package api

import (
	"errors"
	"net/http"
	"slices"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

type line struct {
	Name  string           `json:"name,omitempty"`
	State domain.LineState `json:"state"`
	Cause *string          `json:"cause"`
	Run   *string          `json:"run"`
}

type set struct {
	ID        string          `json:"id"`
	Owner     string          `json:"owner"`
	Kind      string          `json:"kind"`
	Adapter   string          `json:"adapter"`
	Scenario  string          `json:"scenario"`
	Level     string          `json:"level"`
	Limits    domain.Limits   `json:"limits"`
	Place     string          `json:"place"`
	Inputs    domain.Inputs   `json:"inputs"`
	State     domain.SetState `json:"state"`
	Cause     *string         `json:"cause"`
	Plan      line            `json:"plan"`
	Lines     []line          `json:"lines"`
	Report    *part           `json:"report"`
	CreatedAt string          `json:"created_at"`
	EndedAt   *string         `json:"ended_at"`
}

// showSet answers with a set and its lines.
func (h *Handlers) showSet(w http.ResponseWriter, r *http.Request, status int, s domain.Set) error {
	lines, err := h.Store.Lines(r.Context(), s.ID)
	if err != nil {
		return err
	}
	out := set{ID: s.ID, Owner: s.Owner, Kind: s.Kind, Adapter: s.Adapter, Scenario: s.Scenario, Level: s.Level, Limits: s.Limits, Place: s.Place,
		Inputs: s.Inputs, State: s.State, Cause: s.Cause, Lines: []line{}, CreatedAt: moment(s.CreatedAt)}
	if s.EndedAt != nil {
		at := moment(*s.EndedAt)
		out.EndedAt = &at
	}
	for _, l := range lines {
		v := line{Name: l.Name, State: l.State, Cause: l.Cause}
		if l.Run != "" {
			v.Run = &l.Run
		}
		switch l.Number {
		case 0:
			out.Plan = v
		case domain.ReportLine:
			p, err := h.reportOf(r, l)
			if err != nil {
				return err
			}
			if p != nil {
				out.Report = &part{Bytes: p.Bytes, SHA384: p.SHA384}
			}
		default:
			out.Lines = append(out.Lines, v)
		}
	}
	return httpx.JSON(w, status, out)
}

// reportOf finds the report that a run gave, or nil. A run that was stopped or failed may have left half of one.
func (h *Handlers) reportOf(r *http.Request, l domain.Line) (*domain.ResultPart, error) {
	if l.State != domain.LineCompleted {
		return nil, nil
	}
	parts, err := h.Store.Result(r.Context(), l.Run)
	return domain.Named(parts, domain.ReportFile), err
}

// report answers with the report of a set, also when lines of it failed.
func (h *Handlers) report(w http.ResponseWriter, r *http.Request) error {
	found, err := h.ownSet(r, MayRead)
	if err != nil {
		return err
	}
	if h.removed(found.EndedAt) {
		return errs.New("result_removed")
	}
	lines, err := h.Store.Lines(r.Context(), found.ID)
	if err != nil {
		return err
	}
	for _, l := range lines {
		if l.Number != domain.ReportLine {
			continue
		}
		p, err := h.reportOf(r, l)
		if err != nil {
			return err
		}
		if p != nil {
			return h.send(w, r, domain.Run{ID: l.Run, Set: found.ID}, *p)
		}
	}
	return errs.New("not_found")
}

func (h *Handlers) createSet(w http.ResponseWriter, r *http.Request) error {
	owner, err := owner(r, MayCreate)
	if err != nil {
		return err
	}
	in := domain.SetRequest{Limits: domain.Limits{TimeSeconds: domain.DefaultTime}}
	key, hash, err := request(r, &in)
	if err != nil {
		return err
	}
	if field := in.Check(); field != "" {
		return httpx.Invalid(field)
	}
	// A repeat gets its set also when the places have changed since.
	first, err := h.Store.SetByKey(r.Context(), owner, key, hash)
	if err != nil {
		return fault(err)
	}
	if first == nil {
		at, err := h.Store.Place(r.Context(), in.Place)
		if errors.Is(err, store.ErrNoPlace) && in.Place != "" {
			return httpx.Invalid("place")
		}
		if err != nil {
			return fault(err)
		}
		if !slices.Contains(at.Adapters, in.Adapter) {
			return httpx.Invalid("adapter")
		}
		if in.Level == "" {
			in.Level = at.DefaultLevel
		}
		made, err := h.Store.CreateSet(r.Context(), domain.Set{ID: ids.New("set"), Owner: owner, Kind: in.Kind, Adapter: in.Adapter,
			Scenario: in.Scenario, Level: in.Level, Limits: in.Limits, Inputs: in.Inputs, Place: at.ID}, key, hash)
		if err != nil {
			return fault(err)
		}
		first = &made
	}
	w.Header().Set("Location", "/gleipnir/v1/sets/"+first.ID)
	return h.showSet(w, r, http.StatusCreated, *first)
}

// ownSet finds the set of the address, if it is the caller's.
func (h *Handlers) ownSet(r *http.Request, permission string) (*domain.Set, error) {
	owner, err := owner(r, permission)
	if err != nil {
		return nil, err
	}
	id := r.PathValue("id")
	if !ids.Valid(id, "set") {
		return nil, errs.New("not_found")
	}
	found, err := h.Store.Set(r.Context(), owner, id)
	if err == nil && found == nil {
		err = errs.New("not_found")
	}
	return found, err
}

func (h *Handlers) readSet(w http.ResponseWriter, r *http.Request) error {
	found, err := h.ownSet(r, MayRead)
	if err != nil {
		return err
	}
	return h.showSet(w, r, http.StatusOK, *found)
}

func (h *Handlers) stopSet(w http.ResponseWriter, r *http.Request) error {
	found, err := h.ownSet(r, MayControl)
	if err != nil {
		return err
	}
	if err := h.Store.AskStopSet(r.Context(), found.ID); err != nil {
		return err
	}
	if found, err = h.ownSet(r, MayControl); err != nil {
		return err
	}
	return h.showSet(w, r, http.StatusOK, *found)
}
