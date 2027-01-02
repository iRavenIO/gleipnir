package api

import (
	"net/http"
	"regexp"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/httpx"
)

var sealForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// calls takes the calls of a run that its gateway let out or refused. The member counts the records of its own log, so that calls which
// come twice are kept once.
func (h *Handlers) calls(w http.ResponseWriter, r *http.Request) error {
	on, _, err := h.had(r)
	if err != nil {
		return err
	}
	var in struct {
		After int64          `json:"after"`
		Read  int64          `json:"read"`
		Calls []domain.Calls `json:"calls"`
		Seal  string         `json:"seal"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	switch {
	case in.After < 0:
		return httpx.Invalid("after")
	case in.Read < in.After || in.Read > 1<<53 || in.Read == in.After && len(in.Calls) > 0:
		return httpx.Invalid("read")
	case len(in.Calls) > domain.MostCalls:
		return httpx.Invalid("calls")
	case in.Seal != "" && !sealForm.MatchString(in.Seal):
		return httpx.Invalid("seal")
	}
	// The clock of a cluster may go before that of the installation.
	latest := time.Now().Add(24*time.Hour).Unix() / 60
	for _, c := range in.Calls {
		if !c.Valid(latest) {
			return httpx.Invalid("calls")
		}
	}
	read, over, err := h.Store.Count(r.Context(), store.Counted{On: on, After: in.After, Read: in.Read, Calls: in.Calls, Seal: in.Seal})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, struct {
		Read int64 `json:"read"`
		Over bool  `json:"over,omitempty"`
	}{read, over})
}
