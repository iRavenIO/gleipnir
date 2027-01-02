// Package api holds the routes of the service api.
package api

import (
	"net/http"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/ledger"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
)

// The permissions of who runs something. Each reaches the caller's own runs only.
const (
	MayCreate = "gleipnir.run.create"
	// MayGiveKeys lets a create give the run keys, beside MayCreate.
	MayGiveKeys = "gleipnir.key.give"
	MayRead     = "gleipnir.run.read"
	MayControl  = "gleipnir.run.control"
)

// MayManage is the permission of who takes clusters in and lets them go.
const MayManage = "gleipnir.place.manage"

// The settings of the level of a run: that of a run that names none, and who may ask for which.
const (
	DefaultLevel = "gleipnir.level.default"
	RunLevels    = "gleipnir.run.levels"
)

// Origins is the setting with the programs that may start a run with an origin, by the clients of their keys.
const Origins = "gleipnir.origin.clients"

// memberRate is how many calls a minute a controller may make.
const memberRate = 3000

// Handlers answers the routes.
type Handlers struct {
	Store *store.Store
	Files files.Store
	// Members checks who is a member. It is nil in an installation without keys of administrators.
	Members *members.Directory
	// ListWait is how long a member waits for a newer list, or 0 for the usual time.
	ListWait time.Duration
	// Credentials are those of runs that reach the installation, and Address is where their programs find it.
	Credentials Credentials
	Address     func() string
	// Settings has DefaultLevel, RunLevels and Origins.
	Settings interface {
		Text(name string) string
		Map(name string) map[string]string
	}
	// Ledger tells of runs at a lower level.
	Ledger ledger.Ledger
}

// Routes registers the routes.
func (h *Handlers) Routes(rt *authz.Router) {
	rt.Handle("POST /gleipnir/v1/runs", h.create, authz.Rule{Permission: MayCreate, Run: true})
	rt.Handle("GET /gleipnir/v1/runs", h.list, authz.Rule{Permission: MayRead, Run: true})
	rt.Handle("PUT /gleipnir/v1/origins/{id}/close", h.closeOrigin, authz.Rule{Permission: MayCreate})
	rt.Handle("GET /gleipnir/v1/runs/{id}", h.read, authz.Rule{Permission: MayRead, Run: true})
	rt.Handle("POST /gleipnir/v1/runs/{id}/stop", h.stop, authz.Rule{Permission: MayControl, Run: true})
	rt.Handle("GET /gleipnir/v1/runs/{id}/events", h.events, authz.Rule{Permission: MayRead, Run: true})
	rt.Handle("GET /gleipnir/v1/runs/{id}/inputs/{input}", h.input, authz.Rule{Permission: MayRead, Run: true})
	rt.Handle("PUT /gleipnir/v1/runs/{id}/inputs/{input}", h.put, authz.Rule{Permission: MayCreate, Run: true})
	rt.Handle("GET /gleipnir/v1/members", h.listMembers, authz.Rule{Permission: MayManage})
	rt.Handle("PATCH /gleipnir/v1/members", h.changeMembers, authz.Rule{Permission: MayManage})
	rt.Handle("PATCH /gleipnir/v1/members/{id}", h.changeMembers, authz.Rule{Permission: MayManage})
	rt.Handle("GET /gleipnir/v1/members/{id}/runs", h.runsOnMember, authz.Rule{Permission: MayManage})
	rt.Handle("POST /gleipnir/v1/members/words", h.makeWord, authz.Rule{Permission: MayManage})
	// A controller is no caller of Odin: it shows a word, and later the key it got for it.
	rt.Handle("POST /gleipnir/member/v1/join", h.join, authz.Rule{AllowAnonymous: true})
	for pattern, handler := range map[string]func(http.ResponseWriter, *http.Request) error{
		"POST /gleipnir/member/v1/call":                                       h.memberCall,
		"GET /gleipnir/member/v1/list":                                        h.memberList,
		"GET /gleipnir/member/v1/token":                                       h.memberToken,
		"POST /gleipnir/member/v1/key":                                        h.memberKey,
		"POST /gleipnir/member/v1/take":                                       h.takeRuns,
		"POST /gleipnir/member/v1/placed":                                     h.placed,
		"POST /gleipnir/member/v1/went_back":                                  h.wentBack,
		"POST /gleipnir/member/v1/restored":                                   h.restored,
		"POST /gleipnir/member/v1/events":                                     h.memberEvents,
		"GET /gleipnir/member/v1/runs/{id}/{number}/needs":                    h.needs,
		"POST /gleipnir/member/v1/runs/{id}/{number}/credential":              h.credential,
		"POST /gleipnir/member/v1/runs/{id}/{number}/keys":                    h.keys,
		"GET /gleipnir/member/v1/runs/{id}/{number}/workspace/{position}":     h.folderPiece,
		"POST /gleipnir/member/v1/runs/{id}/{number}/started":                 h.started,
		"POST /gleipnir/member/v1/runs/{id}/{number}/calls":                   h.calls,
		"POST /gleipnir/member/v1/runs/{id}/{number}/state":                   h.report,
		"PUT /gleipnir/member/v1/runs/{id}/{number}/result/{part}/{position}": h.resultPiece,
		"POST /gleipnir/member/v1/runs/{id}/{number}/result/{part}":           h.resultWhole,
	} {
		// All runs of a cluster come from one address, and each needs several calls.
		rt.Handle(pattern, handler, authz.Rule{AllowAnonymous: true}, httpx.Rate("member", memberRate))
	}
	rt.Handle("GET /gleipnir/v1/runs/{id}/result", h.result, authz.Rule{Permission: MayRead, Run: true})
	rt.Handle("GET /gleipnir/v1/runs/{id}/result/{path...}", h.resultPart, authz.Rule{Permission: MayRead, Run: true})
}

// owner is whom the runs of a caller belong to: the user, or the client of a key that acts for nobody, which outlives the key. A key
// without a client stands for itself. A key that acts for a user opens no more than the user's role does. A run belongs to whom its
// parent belongs to.
func owner(r *http.Request, permission string) (string, error) {
	c := credential.From(r.Context())
	switch {
	case c.Kind == credential.Run && c.User != "":
		return c.User, nil
	case c.Kind == credential.User && c.User != "":
		return c.User, nil
	case c.Kind == credential.Key && c.User == "" && c.Client != "":
		return c.Client, nil
	case c.Kind == credential.Key && c.User == "" && c.Key != "":
		return c.Key, nil
	case c.Kind == credential.Key && c.User != "" && authz.RoleHolds(c.ActingRole, permission):
		return c.User, nil
	}
	return "", errs.New("forbidden")
}

func moment(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z07:00") }

// givenLevel is the level of a run, the one that it asked for, and who allowed a lower one.
type givenLevel struct {
	Level     string `json:"level,omitempty"`
	Asked     string `json:"level_asked,omitempty"`
	LoweredBy string `json:"level_lowered_by,omitempty"`
}

func showLevel(l *domain.GivenLevel) givenLevel {
	if l == nil {
		return givenLevel{}
	}
	return givenLevel(*l)
}

type run struct {
	ID     string `json:"id"`
	Owner  string `json:"owner"`
	Kind   string `json:"kind"`
	Parent string `json:"parent,omitempty"`
	// Origin is that of a run that a program started for a reason of its own.
	Origin *domain.Origin `json:"origin,omitempty"`
	givenLevel
	Image     string        `json:"image"`
	Command   []string      `json:"command"`
	Limits    domain.Limits `json:"limits"`
	Place     string        `json:"place"`
	Inputs    domain.Inputs `json:"inputs"`
	Outputs   []string      `json:"outputs"`
	Scopes    []string      `json:"scopes,omitempty"`
	Keys      []domain.Key  `json:"keys,omitempty"`
	State     domain.State  `json:"state"`
	Cause     *string       `json:"cause"`
	CreatedAt string        `json:"created_at"`
	EndedAt   *string       `json:"ended_at"`
	Lost      *lost         `json:"lost,omitempty"`
}

// lost is what is known of a run that the clusters gave up.
type lost struct {
	// SurelyEndedAt is the moment after which the run cannot live any more.
	SurelyEndedAt string `json:"surely_ended_at"`
	// End is what its cluster told after all.
	End *lateEnd `json:"end"`
}

type lateEnd struct {
	State      domain.State `json:"state"`
	Cause      string       `json:"cause"`
	ExitStatus *int64       `json:"exit_status"`
	At         string       `json:"at"`
}

func show(r domain.Run) run {
	out := run{ID: r.ID, Owner: r.Owner, Kind: r.Kind, Parent: r.Parent, Origin: r.Origin, givenLevel: showLevel(&r.GivenLevel), Image: r.Image, Command: r.Command, Limits: r.Limits,
		Place: r.Place, Inputs: r.Inputs, Outputs: r.Outputs, Scopes: r.Scopes, Keys: r.Keys, State: r.State, Cause: r.Cause, CreatedAt: moment(r.CreatedAt)}
	if r.EndedAt != nil {
		at := moment(*r.EndedAt)
		out.EndedAt = &at
	}
	if r.State == domain.Lost && r.ContactAt != nil {
		out.Lost = &lost{SurelyEndedAt: moment(domain.Placement{Limits: r.Limits}.SurelyEnded(*r.ContactAt))}
		if l := r.Late; l != nil {
			out.Lost.End = &lateEnd{l.State, l.Cause, l.ExitStatus, moment(l.At)}
		}
	}
	return out
}

// event has the fields of its type only.
type event struct {
	Position int64        `json:"position"`
	At       string       `json:"at"`
	Type     string       `json:"type"`
	State    domain.State `json:"state,omitempty"`
	Cause    *string      `json:"cause,omitempty"`
	Stream   string       `json:"stream,omitempty"`
	Data     []byte       `json:"data,omitempty"`
	Bytes    int64        `json:"bytes,omitempty"`
	// Only the first event has them.
	givenLevel
}
