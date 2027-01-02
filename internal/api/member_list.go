package api

import (
	"cmp"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/signed"
)

const (
	// listWait is how long a call for a newer list waits for one.
	listWait = 30 * time.Second
	listLook = time.Second
	// mostAhead bounds by how much a member can know a later list than the one here. A database that was put back is behind by a few
	// hundred. Without a bound one false number would use up all versions.
	mostAhead = 1_000_000
)

// number reads a version in the query. One that is absent is 0.
func number(r *http.Request, name string) (int64, error) {
	n, err := strconv.ParseInt(cmp.Or(r.URL.Query().Get(name), "0"), 10, 64)
	if err != nil || n < 0 || n > mostTerm {
		return 0, httpx.Invalid(name)
	}
	return n, nil
}

// memberList gives a member the signed list when it is newer than the one it has, and waits a while for that. Without a newer one the
// answer has no list.
func (h *Handlers) memberList(w http.ResponseWriter, r *http.Request) error {
	e, _, err := h.confirmed(r)
	if err != nil {
		return err
	}
	after, err := number(r, "after")
	if err != nil {
		return err
	}
	changes, err := number(r, "changes")
	if err != nil {
		return err
	}
	office := store.Office{Store: h.Store}
	wait := time.NewTimer(cmp.Or(h.ListWait, listWait))
	defer wait.Stop()
	look := time.NewTicker(listLook)
	defer look.Stop()
	for first := true; ; first = false {
		s, d, err := office.Listed(r.Context())
		if err != nil {
			return err
		}
		if first {
			if after > s.Version+mostAhead {
				return httpx.Invalid("after")
			}
			if err := h.Store.SawList(r.Context(), e.ID, after); err != nil {
				return err
			}
		}
		if s.Version > after {
			all, newest, err := h.Store.Changes(r.Context(), changes)
			if err != nil {
				return err
			}
			// A change can come between the two reads. The list names fewer then, and the next one names it.
			if over := newest - s.Changes; over > 0 && over <= int64(len(all)) {
				all = all[:int64(len(all))-over]
			}
			return httpx.JSON(w, http.StatusOK, signedList{List: d.Record, Key: &d.Key, Changes: append([]members.Signed{}, all...)})
		}
		select {
		case <-look.C:
		case <-wait.C:
			return httpx.JSON(w, http.StatusOK, signedList{Changes: []members.Signed{}})
		case <-r.Context().Done():
			return r.Context().Err()
		}
	}
}

type signedList struct {
	List    json.RawMessage  `json:"list"`
	Key     *signed.JWK      `json:"key"`
	Changes []members.Signed `json:"changes"`
}

// memberToken gives a member its token for other controllers.
func (h *Handlers) memberToken(w http.ResponseWriter, r *http.Request) error {
	e, _, err := h.confirmed(r)
	if err != nil {
		return err
	}
	d, err := store.Office{Store: h.Store}.Token(r.Context(), e)
	if err != nil {
		return err
	}
	if d == nil {
		return errs.New("list_not_signed")
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, struct {
		Token json.RawMessage `json:"token"`
		Key   signed.JWK      `json:"key"`
	}{d.Record, d.Key})
}

// memberKey notes a new public key of a member, signed with the one it has. It counts once an administrator has signed it too.
func (h *Handlers) memberKey(w http.ResponseWriter, r *http.Request) error {
	e, _, err := h.confirmed(r)
	if err != nil {
		return err
	}
	var in struct {
		PublicKey string `json:"public_key"`
		Signature string `json:"signature"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	if !members.ValidKey(in.PublicKey) || in.PublicKey == e.PublicKey {
		return httpx.Invalid("public_key")
	}
	if !members.KeySigned(h.Members.Trust.Installation, e.ID, e.PublicKey, in.PublicKey, in.Signature) {
		return errs.New("key_not_signed")
	}
	if err := h.Store.AskKey(r.Context(), e.ID, in.PublicKey, in.Signature); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Fingerprint string `json:"fingerprint"`
	}{h.Members.Trust.Fingerprint(in.PublicKey, e.CorePin)})
}

// listKey is the thumbprint of the key that signs the list, or nil before there is one.
func (h *Handlers) listKey(r *http.Request) (*string, error) {
	k, err := h.Store.ListKey(r.Context())
	if err != nil || k == nil {
		return nil, err
	}
	public, err := k.Key()
	if err != nil {
		return nil, err
	}
	print, err := signed.Thumbprint(public)
	return &print, err
}
