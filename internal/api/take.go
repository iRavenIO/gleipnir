package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	// mostTaken is how many runs one call takes in.
	mostTaken = 1000
	// mostHeld is how many bytes a leader may send of what it holds, after a restore.
	mostHeld = 16 << 20
	// mostTerm keeps terms inside what every JSON reader can hold.
	mostTerm = 1 << 53
	// tries is how often a call is answered anew when the members change meanwhile.
	tries = 3
)

func init() {
	errs.Register("no_vote", 403, "Only a member with a vote can lead.")
	errs.Register("not_leader", 409, "Another leader, or a newer round, was seen.")
	errs.Register("term_too_far", 409, "The term is too far above the last one.")
	errs.Register("log_went_back", 409, "The log of the clusters went back. An administrator begins a new round.")
	errs.Register("restored", 409, "The database was put back. Send first what the clusters hold.")
	errs.Register("not_placed", 403, "The member does not have this run under this number.")
	errs.Register("not_taken", 409, "No such run was taken in, or it may not go to this member.")
	errs.Register("already_placed", 409, "The run was placed in an earlier round.")
	errs.Register("run_over", 409, "The run has ended, or it is to stop.")
	errs.Register("run_started", 409, "The run was made already.")
}

func memberFault(err error) error {
	var put store.Restore
	if errors.As(err, &put) {
		return errs.New("restored", map[string]any{"restore": string(put)})
	}
	for of, code := range map[error]string{store.ErrNotLeader: "not_leader", store.ErrTermTooFar: "term_too_far", store.ErrWentBack: "log_went_back",
		store.ErrNotPlaced: "not_placed", store.ErrNotTaken: "not_taken", store.ErrPlaced: "already_placed",
		store.ErrOver: "run_over", store.ErrStarted: "run_started"} {
		if errors.Is(err, of) {
			return errs.New(code)
		}
	}
	return err
}

// leaderWords are in the body of every call that only a leader may make.
type leaderWords struct {
	Protocol int64 `json:"protocol"`
	Round    int64 `json:"round"`
	Term     int64 `json:"term"`
	// Seen is that of the last answer to take, also of one that gave no run.
	Seen string `json:"seen"`
}

// asLeader reads the body and calls do for a member that may lead, again when the members change meanwhile. Whether its term
// is the one that counts says the store, together with the write.
func (h *Handlers) asLeader(r *http.Request, in any, words *leaderWords, most int64, do func(store.Leader) error) error {
	for try := 1; ; try++ {
		e, list, err := h.confirmed(r)
		if err != nil {
			return err
		}
		if !e.Vote {
			return errs.New("no_vote")
		}
		if try == 1 {
			if err := httpx.Decode(r, in, most); err != nil {
				return err
			}
		}
		if err := spoken(words.Protocol); err != nil {
			return err
		}
		seen, ok := store.ReadCount(words.Seen)
		switch {
		case words.Term < 1 || words.Term > mostTerm:
			return httpx.Invalid("term")
		case !ok:
			return httpx.Invalid("seen")
		case words.Round != list.Round:
			return errs.New("not_leader")
		}
		err = do(store.Leader{Member: e.ID, Term: words.Term, Seen: seen, List: list})
		if !errors.Is(err, store.ErrListMoved) || try == tries {
			return memberFault(err)
		}
	}
}

type takenRun struct {
	ID string `json:"id"`
	// Owner is the name of the owner's namespace on the clusters. Who that is stays here.
	Owner string `json:"owner"`
	Level string `json:"level"`
	// Members are those that it may go to, if it is bound.
	Members []string `json:"members"`
}

type openPlacement struct {
	Run    string `json:"run"`
	Member string `json:"member"`
	Number string `json:"number"`
}

func (h *Handlers) takeRuns(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		leaderWords
		Want int  `json:"want"`
		Open bool `json:"open"`
	}
	out := struct {
		Seen string     `json:"seen"`
		Runs []takenRun `json:"runs"`
		// Placements are the open ones of the round, for a call with open.
		Placements []openPlacement `json:"placements"`
	}{Runs: []takenRun{}, Placements: []openPlacement{}}
	// One id for all tries: a try whose answer was given up took its runs already.
	call := ids.New("tak")
	if err := h.asLeader(r, &in, &in.leaderWords, httpx.MaxBody, func(l store.Leader) error {
		var runs []store.Taken
		var open []domain.Placement
		var seen store.Count
		var err error
		switch {
		case in.Open && in.Want != 0, !in.Open && (in.Want < 1 || in.Want > mostTaken):
			return httpx.Invalid("want")
		case in.Open:
			runs, open, seen, err = h.Store.Open(r.Context(), l)
		default:
			runs, seen, err = h.Store.Take(r.Context(), l, call, in.Want)
		}
		if err != nil {
			return err
		}
		out.Seen = seen.String()
		of := make([]string, 0, len(runs))
		for _, t := range runs {
			of = append(of, t.Owner)
		}
		spaces, err := h.Store.Spaces(r.Context(), of)
		if err != nil {
			return err
		}
		for _, t := range runs {
			out.Runs = append(out.Runs, takenRun{t.ID, spaces[t.Owner], t.Level, t.Bound})
		}
		for _, p := range open {
			out.Placements = append(out.Placements, openPlacement{p.Run, p.Member, p.Number.String()})
		}
		return nil
	}); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func nothing(w http.ResponseWriter) error { return httpx.JSON(w, http.StatusOK, struct{}{}) }

func (h *Handlers) placed(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		leaderWords
		openPlacement
		State domain.PlacementState `json:"state"`
		// Contact is for a run that is lost: the last moment at which its member can have heard from a leader.
		Contact *time.Time `json:"last_contact"`
	}
	if err := h.asLeader(r, &in, &in.leaderWords, httpx.MaxBody, func(l store.Leader) error {
		p, field := in.placement()
		if field != "" {
			return httpx.Invalid(field)
		}
		p.State = in.State
		if at := in.Contact; at != nil {
			ms := at.UnixMilli()
			if in.State != domain.PlacementLost || ms < 0 || ms > h.Store.Clock.Now().Add(domain.WrongClock).UnixMilli() {
				return httpx.Invalid("last_contact")
			}
			p.ContactAt = &ms
		}
		switch in.State {
		case domain.Placed:
			if p.Number.Round != l.List.Round {
				return httpx.Invalid("number")
			}
			if _, ok := l.List.Confirmed(p.Member); !ok {
				return httpx.Invalid("member")
			}
			return h.Store.Placed(r.Context(), l, p)
		case domain.PlacementEnded, domain.PlacementLost:
			stands, err := h.Store.Closed(r.Context(), l, p)
			if err != nil || stands != domain.PlacementLost {
				return err
			}
			return h.lost(r.Context(), p)
		}
		return httpx.Invalid("state")
	}); err != nil {
		return err
	}
	return nothing(w)
}

// lost ends a run whose placement is lost. What came of its output stands before the end.
func (h *Handlers) lost(ctx context.Context, p domain.Placement) error {
	last, err := files.LastPosition(ctx, h.Files, files.Pieces(files.Of(p.Run), p.Number))
	if err != nil {
		return away(err)
	}
	_, err = h.Store.Report(ctx, store.Report{On: p, To: domain.Lost, Output: last, Cause: domain.LostCause})
	return err
}

// placement reads the words, or names the first field that is wrong.
func (o openPlacement) placement() (domain.Placement, string) {
	number, err := domain.ReadPlaceNumber(o.Number)
	switch {
	case !ids.Valid(o.Run, "run"):
		return domain.Placement{}, "run"
	case !ids.Valid(o.Member, "mem"):
		return domain.Placement{}, "member"
	case err != nil:
		return domain.Placement{}, "number"
	}
	return domain.Placement{Run: o.Run, Member: o.Member, Number: number}, ""
}

func (h *Handlers) wentBack(w http.ResponseWriter, r *http.Request) error {
	var in leaderWords
	if err := h.asLeader(r, &in, &in, httpx.MaxBody, func(l store.Leader) error { return h.Store.WentBack(r.Context(), l) }); err != nil {
		return err
	}
	return nothing(w)
}

// restored takes what the leader holds, when this database was put back from a backup.
func (h *Handlers) restored(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		leaderWords
		// Restore is what the answer restored named.
		Restore    string          `json:"restore"`
		Since      time.Time       `json:"log_whole_since"`
		Runs       []string        `json:"runs"`
		Placements []openPlacement `json:"placements"`
		Ended      []string        `json:"ended"`
	}
	unknown, seen := []string{}, store.Count{}
	if err := h.asLeader(r, &in, &in.leaderWords, mostHeld, func(l store.Leader) error {
		held := store.Held{Runs: in.Runs, Ended: in.Ended, Since: in.Since.UnixMilli()}
		if in.Since.IsZero() {
			return httpx.Invalid("log_whole_since")
		}
		notRun := func(id string) bool { return !ids.Valid(id, "run") }
		if slices.ContainsFunc(in.Runs, notRun) {
			return httpx.Invalid("runs")
		}
		if slices.ContainsFunc(in.Ended, notRun) {
			return httpx.Invalid("ended")
		}
		for _, o := range in.Placements {
			p, field := o.placement()
			if field != "" || p.Number.Round != l.List.Round {
				return httpx.Invalid("placements")
			}
			held.Open = append(held.Open, p)
		}
		var err error
		unknown, seen, err = h.Store.Restored(r.Context(), l, store.Restore(in.Restore), held)
		return err
	}); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Unknown []string `json:"unknown"`
		Seen    string   `json:"seen"`
	}{unknown, seen.String()})
}

// held reads the run and the number of the address for the member that calls. The number must be of the round that stands.
func (h *Handlers) held(r *http.Request) (domain.Placement, error) {
	p, round, err := h.had(r)
	if err == nil && p.Number.Round != round {
		err = errs.New("not_placed")
	}
	return p, err
}

// had is held for a number of any round, and gives the round that stands.
func (h *Handlers) had(r *http.Request) (p domain.Placement, round int64, err error) {
	e, list, err := h.confirmed(r)
	if err != nil {
		return p, 0, err
	}
	number, err := domain.ReadPlaceNumber(r.PathValue("number"))
	if err != nil || !ids.Valid(r.PathValue("id"), "run") {
		return p, 0, errs.New("not_placed")
	}
	return domain.Placement{Run: r.PathValue("id"), Member: e.ID, Number: number}, list.Round, nil
}

type piece struct {
	Position int64  `json:"position"`
	Bytes    int64  `json:"bytes"`
	SHA256   string `json:"sha256"`
}

func (h *Handlers) needs(w http.ResponseWriter, r *http.Request) error {
	p, err := h.held(r)
	if err != nil {
		return err
	}
	run, err := h.Store.Needs(r.Context(), p)
	if err != nil {
		return memberFault(err)
	}
	pieces := []piece{}
	if run.Inputs.Workspace != nil {
		parts, err := h.Store.Parts(r.Context(), run.ID, domain.Workspace)
		if err != nil {
			return err
		}
		for _, i := range parts {
			pieces = append(pieces, piece{i.Position, i.Bytes, i.SHA256})
		}
	}
	spaces, err := h.Store.Spaces(r.Context(), []string{run.Owner})
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, struct {
		ID      string        `json:"id"`
		Owner   string        `json:"owner"`
		Kind    string        `json:"kind"`
		Level   string        `json:"level"`
		Image   string        `json:"image"`
		Command []string      `json:"command"`
		Limits  domain.Limits `json:"limits"`
		Inputs  domain.Inputs `json:"inputs"`
		Outputs []string      `json:"outputs"`
		// Workspace are the pieces of the folder, each to be fetched by its position.
		Workspace []piece `json:"workspace"`
		// Installation is the address that the program reaches, for a run that may.
		Installation string `json:"installation,omitempty"`
		// Keys are those that the gateway of the run puts into calls, without their values.
		Keys []domain.Key `json:"keys,omitempty"`
	}{run.ID, spaces[run.Owner], run.Kind, run.Level, run.Image, run.Command, run.Limits, run.Inputs, run.Outputs, pieces, h.reached(run), run.Keys})
}

// folderPiece sends one piece of the folder to the member that fetched the needs, also after it made the run, since the
// folder goes into a run that is there.
func (h *Handlers) folderPiece(w http.ResponseWriter, r *http.Request) error {
	p, _, err := h.had(r)
	if err != nil {
		return err
	}
	if err := h.Store.Holds(r.Context(), p); err != nil {
		return memberFault(err)
	}
	parts, err := h.Store.Parts(r.Context(), p.Run, domain.Workspace)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(parts, func(i domain.InputPart) bool { return strconv.FormatInt(i.Position, 10) == r.PathValue("position") })
	if i < 0 {
		return errs.New("not_found")
	}
	body, err := h.Files.Get(r.Context(), parts[i].Object)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(parts[i].Bytes, 10))
	w.Header().Set("Cache-Control", "no-store")
	_, err = io.CopyN(w, body, parts[i].Bytes)
	return err
}

func (h *Handlers) started(w http.ResponseWriter, r *http.Request) error {
	p, err := h.held(r)
	if err != nil {
		return err
	}
	if err := h.Store.Started(r.Context(), p); err != nil {
		return memberFault(err)
	}
	return nothing(w)
}

// mostCause is how many characters the cause of an end may have.
const mostCause = 2048

// report takes the state of a run from the member that has it, and says whether to stop it. A run goes on when a new round begins, so
// its number may be of an older one.
func (h *Handlers) report(w http.ResponseWriter, r *http.Request) error {
	p, _, err := h.had(r)
	if err != nil {
		return err
	}
	var in struct {
		State      domain.State `json:"state"`
		Cause      string       `json:"cause"`
		ExitStatus *int64       `json:"exit_status"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	ended := in.State.Ended()
	switch in.State {
	case domain.Preparing, domain.Starting, domain.Running, domain.Completed, domain.Failed, domain.Interrupted:
	default:
		return httpx.Invalid("state")
	}
	if ended != (in.Cause != "") || utf8.RuneCountInString(in.Cause) > mostCause || strings.ContainsFunc(in.Cause, unicode.IsControl) {
		return httpx.Invalid("cause")
	}
	if e := in.ExitStatus; in.State == domain.Completed && (e == nil || *e != 0) ||
		e != nil && (*e < 0 || *e > 255 || in.State != domain.Completed && in.State != domain.Failed) {
		return httpx.Invalid("exit_status")
	}
	// All output that is kept stands before the end.
	var last int64
	if ended {
		if last, err = files.LastPosition(r.Context(), h.Files, files.Pieces(files.Of(p.Run), p.Number)); err != nil {
			return away(err)
		}
	}
	stop, err := h.Store.Report(r.Context(), store.Report{On: p, To: in.State, Output: last, Cause: in.Cause, ExitStatus: in.ExitStatus})
	if err != nil {
		return memberFault(err)
	}
	if ended {
		stop = ""
	}
	return httpx.JSON(w, http.StatusOK, struct {
		// Stop is the cause for which the member is to end the run.
		Stop string `json:"stop,omitempty"`
	}{stop})
}

type runOnMember struct {
	Run    string                `json:"run"`
	Owner  string                `json:"owner"`
	Number string                `json:"number"`
	State  domain.PlacementState `json:"state"`
	// Note says how far a state is to be believed.
	Note          string  `json:"note"`
	PlacedAt      string  `json:"placed_at"`
	NeedsAt       *string `json:"needs_at"`
	StartedAt     *string `json:"started_at"`
	EndedAt       *string `json:"ended_at"`
	LastCall      *string `json:"last_call"`
	SurelyEndedAt *string `json:"surely_ended_at"`
}

func momentOr(at *int64) *string {
	if at == nil {
		return nil
	}
	s := moment(*at)
	return &s
}

// runsOnMember shows an administrator what a member had, also to know which keys it could have fetched.
func (h *Handlers) runsOnMember(w http.ResponseWriter, r *http.Request) error {
	if _, err := owner(r, MayManage); err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	var before domain.PlaceNumber
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &before); err != nil {
			return err
		}
		if before.Round < 0 || before.Position < 1 {
			return httpx.Invalid("cursor")
		}
	}
	all, err := h.Store.Members(r.Context())
	if err != nil {
		return err
	}
	i := slices.IndexFunc(all, func(m store.Member) bool { return m.ID == r.PathValue("id") })
	if i < 0 {
		return errs.New("not_found")
	}
	found, err := h.Store.PlacementsOf(r.Context(), all[i].ID, before, page.Limit+1)
	if err != nil {
		return err
	}
	var more *string
	if len(found) > page.Limit {
		found = found[:page.Limit]
		s := httpx.EncodeCursor(found[len(found)-1].Number)
		more = &s
	}
	now, out := h.Store.Clock.Now().UnixMilli(), []runOnMember{}
	for _, p := range found {
		last := p.LastContact(all[i].LastCall)
		v := runOnMember{Run: p.Run, Owner: p.Owner, Number: p.Number.String(), State: p.Shown(now, last), PlacedAt: moment(p.PlacedAt),
			NeedsAt: momentOr(p.NeedsAt), StartedAt: momentOr(p.StartedAt), EndedAt: momentOr(p.EndedAt), LastCall: momentOr(all[i].LastCall)}
		if p.State == domain.Placed && v.State != p.State {
			end := p.SurelyEnded(last)
			v.SurelyEndedAt, v.Note = momentOr(&end), "The member has stopped calling."
			if v.State == domain.PlacementLost {
				v.Note = "Not confirmed by the clusters."
			}
		}
		if p.State == domain.PlacementLost && p.RunState == domain.Lost {
			end := p.SurelyEnded(last)
			v.SurelyEndedAt, v.Note = momentOr(&end), "The clusters gave the run up. It may still live until surely_ended_at."
		}
		out = append(out, v)
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Runs []runOnMember `json:"runs"`
		Next *string       `json:"next_cursor"`
	}{out, more})
}

// where finds the place of a new run that has its image: one that needs no confirmation, which only a program built for tests has,
// or the cluster that the signed changes say is active. The leader of the clusters may choose another for a run that names none.
func (h *Handlers) where(r *http.Request, id, image string) (store.Place, error) {
	at, err := h.Store.Place(r.Context(), id)
	if errors.Is(err, store.ErrNoPlace) && h.Members != nil {
		at, err = h.cluster(r, id)
	}
	if err == nil && !at.HasImage(image) {
		err = errs.New("image_unavailable", map[string]any{"image": image})
	}
	return at, err
}

func (h *Handlers) cluster(r *http.Request, id string) (store.Place, error) {
	list, err := h.Members.List(r.Context())
	if err != nil {
		return store.Place{}, err
	}
	for _, e := range list.Members {
		if e.State != members.Active || id != "" && id != e.ID {
			continue
		}
		said, err := h.Store.Checked(r.Context(), e.ID)
		if err != nil {
			return store.Place{}, err
		}
		if !place.Ready(said) {
			return store.Place{}, errs.New("place_not_ready")
		}
		at := store.Place{ID: e.ID, Kind: store.KindCluster, Offer: domain.Offer{Levels: e.Offers(), ServeBelow: e.ServeBelow}}
		if at.Images, err = h.Store.Images(r.Context(), e.ID); err == nil && e.ServeBelow != "" {
			at.By, err = h.Store.ServeBelowBy(r.Context(), e.ID)
		}
		return at, err
	}
	return store.Place{}, store.ErrNoPlace
}

// said checks what a member says of itself.
func said(s store.Said) error {
	switch {
	case !members.TagsAllowed(s.Tags):
		return httpx.Invalid("tags")
	case len(s.Check) > 0 && (len(s.Check) > 16<<10 || !json.Valid(s.Check) || s.Check[0] != '{'):
		return httpx.Invalid("check")
	case s.Free < 0 || s.Free > 1e6:
		return httpx.Invalid("free")
	case s.Round < 0 || s.Round > mostTerm:
		return httpx.Invalid("round")
	case s.Term < 0 || s.Term > mostTerm:
		return httpx.Invalid("term")
	case s.LogHead < 0 || s.LogHead > mostTerm:
		return httpx.Invalid("log_head")
	case len(s.Images) > domain.MostImages || slices.ContainsFunc(s.Images, func(name string) bool { return !domain.ImageAllowed(name) }):
		return httpx.Invalid("images")
	}
	return nil
}
