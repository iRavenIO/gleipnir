package api

import (
	"errors"
	"net/http"
	"strconv"
	"sync"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/output"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	// mostEvents is the largest body of a batch. Its bytes are in base64.
	mostEvents = 16 << 20
	// mostTold is how many runs one batch has at most, and mostNumber the number of the last event of a run.
	mostTold   = 1000
	mostNumber = 1_000_000
	// keptAtOnce is how many objects one batch writes at a time.
	keptAtOnce = 16
)

// told is output of one run. Its events are numbered from 1, and the first here stands behind After of them, which stand for Stdout
// and Stderr bytes. Without events it asks what is kept.
type told struct {
	Run    string      `json:"run"`
	Number string      `json:"number"`
	After  int64       `json:"after"`
	Stdout int64       `json:"stdout"`
	Stderr int64       `json:"stderr"`
	Events []toldEvent `json:"events"`
}

type toldEvent struct {
	At     int64  `json:"at"`
	Type   string `json:"type"`
	Stream string `json:"stream"`
	Data   []byte `json:"data"`
	Bytes  int64  `json:"bytes"`
	Block  bool   `json:"block"`
}

// keptOutput says how much of the output of a run is kept: its events, and the bytes of each stream that they stand for.
type keptOutput struct {
	Run    string `json:"run"`
	Number string `json:"number"`
	Kept   int64  `json:"kept"`
	Stdout int64  `json:"stdout"`
	Stderr int64  `json:"stderr"`
	// Over says that the member does not have the run under this number, or that the run has ended.
	Over bool `json:"over,omitempty"`
}

func (e toldEvent) valid() bool {
	if e.At < 1 || e.Stream != output.Out && e.Stream != output.Err {
		return false
	}
	switch e.Type {
	case domain.EventOutput:
		return len(e.Data) > 0 && len(e.Data) <= output.Block && e.Bytes == 0
	case domain.EventGap:
		return len(e.Data) == 0 && e.Bytes > 0 && !e.Block
	}
	return false
}

// memberEvents takes the output of many runs in one call. A batch that comes again writes the same objects again.
func (h *Handlers) memberEvents(w http.ResponseWriter, r *http.Request) error {
	e, _, err := h.confirmed(r)
	if err != nil {
		return err
	}
	var in struct {
		Runs []told `json:"runs"`
	}
	if err := httpx.Decode(r, &in, mostEvents); err != nil {
		return err
	}
	if len(in.Runs) == 0 || len(in.Runs) > mostTold {
		return httpx.Invalid("runs")
	}
	on, had := make([]domain.Placement, len(in.Runs)), map[string]bool{}
	for i, t := range in.Runs {
		field := "runs[" + strconv.Itoa(i) + "]."
		n, err := domain.ReadPlaceNumber(t.Number)
		switch {
		case err != nil:
			return httpx.Invalid(field + "number")
		case !ids.Valid(t.Run, "run") || had[t.Run]:
			return httpx.Invalid(field + "run")
		case t.After < 0 || t.After > mostNumber || t.Stdout < 0 || t.Stderr < 0:
			return httpx.Invalid(field + "after")
		case len(t.Events) > output.ObjectEvents:
			return httpx.Invalid(field + "events")
		}
		for _, e := range t.Events {
			if !e.valid() {
				return httpx.Invalid(field + "events")
			}
		}
		had[t.Run], on[i] = true, domain.Placement{Run: t.Run, Member: e.ID, Number: n}
	}
	known, err := h.Store.Writing(r.Context(), e.ID, on)
	if err != nil {
		return err
	}
	// Output says that a run runs, also when its member has not told so yet.
	var began []domain.Placement
	for i, t := range in.Runs {
		if w, there := known[t.Run]; !there || w.Began > 0 || len(t.Events) == 0 {
			continue
		}
		if _, err := h.Store.Report(r.Context(), store.Report{On: on[i], To: domain.Running}); err != nil && !errors.Is(err, store.ErrNotPlaced) {
			return memberFault(err)
		}
		began = append(began, on[i])
	}
	now, err := h.Store.Writing(r.Context(), e.ID, began)
	if err != nil {
		return err
	}
	for _, p := range began {
		delete(known, p.Run)
		if w, there := now[p.Run]; there {
			known[p.Run] = w
		}
	}

	out, failed := make([]keptOutput, len(in.Runs)), make([]error, len(in.Runs))
	var all sync.WaitGroup
	gate := make(chan struct{}, keptAtOnce)
	for i, t := range in.Runs {
		out[i] = keptOutput{Run: t.Run, Number: t.Number}
		w, there := known[t.Run]
		if !there || len(t.Events) > 0 && w.Began == 0 {
			out[i].Over = true
			continue
		}
		if w.Began == 0 {
			continue
		}
		all.Go(func() {
			gate <- struct{}{}
			defer func() { <-gate }()
			failed[i] = h.keepEvents(r, on[i], w.Began, t, &out[i])
		})
	}
	all.Wait()
	if err := errors.Join(failed...); err != nil {
		return away(err)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"runs": out})
}

// keepEvents writes one object, or says what is there when no event came.
func (h *Handlers) keepEvents(r *http.Request, on domain.Placement, began int64, t told, out *keptOutput) error {
	folder := files.Pieces(files.Of(on.Run), on.Number)
	if len(t.Events) == 0 {
		last, err := files.Last(r.Context(), h.Files, folder)
		if err == nil && last.Position > 0 {
			out.Kept, out.Stdout, out.Stderr = last.Position-began, last.Upto[0], last.Upto[1]
		}
		return err
	}
	upto := [2]int64{t.Stdout, t.Stderr}
	events := make([]domain.Event, len(t.Events))
	for i, e := range t.Events {
		upto = output.Upto(upto, domain.Event{Stream: e.Stream, Data: e.Data, Bytes: e.Bytes})
		events[i] = domain.Event{Position: began + t.After + int64(i) + 1, At: e.At, Type: e.Type, Stream: e.Stream, Data: e.Data, Bytes: e.Bytes, Block: e.Block, Upto: upto}
	}
	out.Kept, out.Stdout, out.Stderr = t.After+int64(len(events)), upto[0], upto[1]
	return files.PutPiece(r.Context(), h.Files, folder, events)
}
