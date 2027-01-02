package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

// memberKey is the header in which a controller shows its key.
const memberKey = "Gleipnir-Member-Key"

// mostChange is how many bytes a request with a signed change may have.
const mostChange = 160 << 10

type tags struct {
	Measured []string `json:"measured"`
	Stated   []string `json:"stated"`
	Granted  []string `json:"granted"`
}

type member struct {
	ID        string        `json:"id"`
	Kind      string        `json:"kind"`
	State     members.State `json:"state"`
	Address   string        `json:"address"`
	Vote      bool          `json:"vote"`
	PublicKey string        `json:"public_key"`
	CorePin   []string      `json:"core_pin"`
	Tags      tags          `json:"tags"`
	Protocol  int64         `json:"protocol"`
	Version   string        `json:"version"`
	CreatedAt string        `json:"created_at"`
	LastCall  *string       `json:"last_call"`
	// What the member says of itself.
	Free        *int64 `json:"free"`
	Round       *int64 `json:"round"`
	Term        *int64 `json:"term"`
	ListVersion *int64 `json:"list_version"`
	// NextKey is the public key that the member asks for.
	NextKey          *string         `json:"next_key"`
	NextKeySignature *string         `json:"next_key_signature"`
	LogHead          *int64          `json:"log_head"`
	Check            json.RawMessage `json:"check"`
	Alarm            *string         `json:"alarm"`
	// What runs get here. Note says it in words where a run may get less than it asks for.
	Levels       []string `json:"levels"`
	Images       []string `json:"images"`
	ServeBelow   string   `json:"serve_below"`
	ServeBelowBy *string  `json:"serve_below_by"`
	Note         string   `json:"note,omitempty"`
	AlarmAt      *string  `json:"alarm_at"`
}

// servedBelow is what everybody must see who looks at a place that serves runs at a lower level.
const servedBelow = "Runs that ask for a machine of their own share the node's kernel here."

type membership struct {
	// ListKey is the thumbprint of the key that signs the list, for the file of the keys.
	ListKey *string          `json:"list_key"`
	Version int64            `json:"version"`
	Round   int64            `json:"round"`
	Members []member         `json:"members"`
	Changes []members.Signed `json:"changes"`
}

func (h *Handlers) directory() (*members.Directory, error) {
	if h.Members == nil {
		return nil, errs.New("members_not_set_up")
	}
	return h.Members, nil
}

func (h *Handlers) listMembers(w http.ResponseWriter, r *http.Request) error {
	if _, err := owner(r, MayManage); err != nil {
		return err
	}
	rows, err := h.Store.Members(r.Context())
	if err != nil {
		return err
	}
	out := membership{Members: []member{}, Changes: []members.Signed{}}
	if out.ListKey, err = h.listKey(r); err != nil {
		return err
	}
	if h.Members != nil {
		list, err := h.Members.List(r.Context())
		if err != nil {
			return err
		}
		changes, _, err := h.Store.Changes(r.Context(), 0)
		if err != nil {
			return err
		}
		out.Version, out.Round, out.Changes = list.Version, list.Round, append(out.Changes, changes...)
	}
	for _, m := range rows {
		v := member{ID: m.ID, Kind: m.Kind, State: m.State, Address: m.Address, Vote: m.Vote, PublicKey: m.PublicKey, CorePin: m.CorePin,
			Tags: tags{m.Measured, m.Stated, m.Tags}, Protocol: m.Protocol, Version: m.Version, CreatedAt: moment(m.CreatedAt),
			LastCall: momentOr(m.LastCall), Free: m.Free, Round: m.Round, Term: m.Term, ListVersion: m.ListVersion, LogHead: m.LogHead,
			Alarm: m.Alarm, AlarmAt: momentOr(m.AlarmAt), Levels: m.Levels, ServeBelow: m.ServeBelow,
			Images: domain.Offer{Images: m.Images}.ImageNames(), NextKey: m.NextKey, NextKeySignature: m.NextKeySignature}
		if m.ServeBelow != "" {
			v.ServeBelowBy, v.Note = &m.ServeBelowBy, servedBelow
		}
		if m.Checked != nil {
			v.Check = json.RawMessage(*m.Checked)
		}
		out.Members = append(out.Members, v)
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) makeWord(w http.ResponseWriter, r *http.Request) error {
	by, err := owner(r, MayManage)
	if err != nil {
		return err
	}
	d, err := h.directory()
	if err != nil {
		return err
	}
	word, hash, err := d.Trust.NewWord()
	if err != nil {
		return err
	}
	expires := h.Store.Clock.Now().Add(members.WordLife).UnixMilli()
	if err := h.Store.AddWord(r.Context(), hash, by, expires); err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusCreated, struct {
		Word      string `json:"word"`
		ExpiresAt string `json:"expires_at"`
	}{word, moment(expires)})
}

// changeMembers takes a change that an administrator signed on a machine of their own. This program checks it and keeps it,
// and has no key to make one.
func (h *Handlers) changeMembers(w http.ResponseWriter, r *http.Request) error {
	by, err := owner(r, MayManage)
	if err != nil {
		return err
	}
	d, err := h.directory()
	if err != nil {
		return err
	}
	var in members.Signed
	if err := httpx.Decode(r, &in, mostChange); err != nil {
		return err
	}
	list, err := d.List(r.Context())
	if err != nil {
		return err
	}
	next, err := list.Next(in)
	if err != nil {
		return refusedChange(err)
	}
	named, err := h.named(r, list, next)
	if err != nil {
		return err
	}
	if id := r.PathValue("id"); id != "" && !slices.Contains(named, id) {
		return httpx.Invalid("id")
	}
	stored, err := h.Store.AddChange(r.Context(), in, by, next)
	if err != nil {
		return err
	}
	if !stored {
		return errs.New("change_too_late")
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Version int64 `json:"version"`
		Round   int64 `json:"round"`
	}{next.Version, next.Round})
}

func refusedChange(err error) error {
	var rule members.Rule
	switch {
	case errors.Is(err, members.ErrSignature):
		return errs.New("change_not_signed")
	case errors.Is(err, members.ErrOld):
		return errs.New("change_too_late")
	case errors.Is(err, members.ErrSecond):
		return errs.New("one_member_only")
	case errors.As(err, &rule):
		return errs.New("change_refused", map[string]any{"rule": string(rule)})
	}
	return err
}

// named lists the members that a change touches. One that is new in the list must be the one that joined.
func (h *Handlers) named(r *http.Request, before, after members.List) ([]string, error) {
	rows, err := h.Store.Members(r.Context())
	if err != nil {
		return nil, err
	}
	var out []string
	for id, e := range after.Members {
		old, there := before.Members[id]
		if there && old.Same(e) {
			if after.Voter == id {
				out = append(out, id) // a new round names its voter
			}
			continue
		}
		out = append(out, id)
		if there {
			continue
		}
		i := slices.IndexFunc(rows, func(m store.Member) bool { return m.ID == id && m.Kind == store.KindCluster })
		if i < 0 || rows[i].PublicKey != e.PublicKey || !slices.Equal(rows[i].CorePin, e.CorePin) {
			return nil, errs.New("change_refused", map[string]any{"rule": "not_joined"})
		}
	}
	return out, nil
}

var versionForm = regexp.MustCompile(`^[0-9A-Za-z.+_-]{1,64}$`)

func (h *Handlers) join(w http.ResponseWriter, r *http.Request) error {
	d, err := h.directory()
	if err != nil {
		return err
	}
	var in struct {
		Protocol  int64    `json:"protocol"`
		Word      string   `json:"word"`
		PublicKey string   `json:"public_key"`
		CoreKeys  []string `json:"core_keys"`
		Address   string   `json:"address"`
		Version   string   `json:"version"`
		// Signature is over the rest, by the holder of the public key.
		Signature string `json:"signature"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	if err := spoken(in.Protocol); err != nil {
		return err
	}
	switch {
	case !members.ValidKey(in.PublicKey):
		return httpx.Invalid("public_key")
	case !members.PinAllowed(in.CoreKeys):
		return httpx.Invalid("core_keys")
	case !members.AddressAllowed(in.Address):
		return httpx.Invalid("address")
	case !versionForm.MatchString(in.Version):
		return httpx.Invalid("version")
	case !members.JoinSigned(in.PublicKey, in.Signature, in.Word, in.Address, in.Version, in.CoreKeys):
		return httpx.Invalid("signature")
	}
	word := members.WordHash(in.Word)
	if word == "" {
		return errs.New("word_refused")
	}
	key := members.NewKey()
	m := store.Member{Entry: members.Entry{ID: ids.New("mem"), PublicKey: in.PublicKey, CorePin: members.Pin(in.CoreKeys), Address: in.Address},
		Protocol: in.Protocol, Version: in.Version}
	joined, err := h.Store.Join(r.Context(), word, m, members.Hash(key))
	if err != nil {
		return err
	}
	if !joined {
		return errs.New("word_refused")
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusCreated, struct {
		ID          string        `json:"id"`
		Key         string        `json:"key"`
		State       members.State `json:"state"`
		Fingerprint string        `json:"fingerprint"`
	}{m.ID, key, members.Pending, d.Trust.Fingerprint(m.PublicKey, m.CorePin)})
}

// spoken refuses a protocol that this program does not speak.
func spoken(protocol int64) error {
	switch {
	case protocol < members.Protocol:
		return errs.New("protocol_too_old", map[string]any{"protocol": members.Protocol})
	case protocol > members.Protocol:
		return httpx.Invalid("protocol")
	}
	return nil
}

// confirmed finds the member that calls. Its row says only which one it is; that it is confirmed say the signed changes.
func (h *Handlers) confirmed(r *http.Request) (members.Entry, members.List, error) {
	d, err := h.directory()
	if err != nil {
		return members.Entry{}, members.List{}, err
	}
	key := r.Header.Get(memberKey)
	if key == "" {
		return members.Entry{}, members.List{}, errs.New("member_unknown")
	}
	row, err := h.Store.MemberByKey(r.Context(), members.Hash(key))
	if err != nil {
		return members.Entry{}, members.List{}, err
	}
	if row == nil {
		return members.Entry{}, members.List{}, errs.New("member_unknown")
	}
	list, err := d.List(r.Context())
	if err != nil {
		return members.Entry{}, members.List{}, err
	}
	e, ok := list.Confirmed(row.ID)
	if !ok {
		return members.Entry{}, members.List{}, errs.New("member_not_confirmed")
	}
	return e, list, nil
}

// memberCall gives a member the signed changes that it does not have, as they were signed. The member checks them itself.
func (h *Handlers) memberCall(w http.ResponseWriter, r *http.Request) error {
	e, list, err := h.confirmed(r)
	if err != nil {
		return err
	}
	var in struct {
		Protocol int64 `json:"protocol"`
		// Members is the version of the list that the member has.
		Members int64           `json:"members"`
		Tags    []string        `json:"tags"`
		Check   json.RawMessage `json:"check"`
		Free    int64           `json:"free"`
		Round   int64           `json:"round"`
		Term    int64           `json:"term"`
		LogHead int64           `json:"log_head"`
		Images  []string        `json:"images"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	if err := spoken(in.Protocol); err != nil {
		return err
	}
	// A member that knows more changes than are stored here is shown to the administrators: this database was put back.
	if in.Members < 0 || in.Members > mostTerm {
		return httpx.Invalid("members")
	}
	says := store.Said{Protocol: in.Protocol, Members: in.Members, Tags: in.Tags, Check: in.Check, Free: in.Free, Round: in.Round, Term: in.Term, LogHead: in.LogHead, Images: in.Images}
	if err := said(says); err != nil {
		return err
	}
	changes, _, err := h.Store.Changes(r.Context(), in.Members)
	if err != nil {
		return err
	}
	if err := h.Store.Called(r.Context(), e.ID, says); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Version int64            `json:"version"`
		Round   int64            `json:"round"`
		State   members.State    `json:"state"`
		Changes []members.Signed `json:"changes"`
	}{list.Version, list.Round, e.State, append([]members.Signed{}, changes...)})
}
