package kubetest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// The namespaces of owners have the rules that the roles of our chart give a real cluster: the account of an owner does what it may there and
// nothing elsewhere, and the controller's own account reaches no run, no access and no Secret in them.

type issued struct {
	space string
	until time.Time
}

var (
	inSpace   = regexp.MustCompile(`/namespaces/(gl-[a-z2-7]{20})/([a-z]+)`)
	tokenPath = regexp.MustCompile(`^/api/v1/namespaces/(gl-[a-z2-7]{20})/serviceaccounts/owner/token$`)
	ownersOwn = map[string]bool{"runs": true, "runaccesses": true, "secrets": true}
)

const tokenLife = 10 * time.Minute

func ofToken(path string) (string, bool) {
	m := tokenPath.FindStringSubmatch(path)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// may judges the credential of a call.
func (s *Server) may(r *http.Request) (int, string) {
	given := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	at := inSpace.FindStringSubmatch(r.URL.Path)
	if given == token {
		if at != nil && ownersOwn[at[2]] {
			return http.StatusForbidden, "Forbidden"
		}
		return http.StatusOK, ""
	}
	is, ok := s.issued[given]
	switch {
	case !ok || !s.Clock.Now().Before(is.until):
		return http.StatusUnauthorized, "Unauthorized"
	case at == nil || at[1] != is.space || !ownersOwn[at[2]]:
		return http.StatusForbidden, "Forbidden"
	}
	return http.StatusOK, ""
}

func (s *Server) issue(w http.ResponseWriter, space string) {
	// The right to ask for a token comes with the binding, and with nothing else.
	if s.objects["/apis/rbac.authorization.k8s.io/v1/namespaces/"+space+"/rolebindings/gleipnir-owner-token"] == nil {
		fail(w, http.StatusForbidden, "Forbidden")
		return
	}
	if s.objects["/api/v1/namespaces/"+space+"/serviceaccounts/owner"] == nil {
		fail(w, http.StatusNotFound, "NotFound")
		return
	}
	t := fmt.Sprintf("token %d of %s", len(s.issued)+1, space)
	s.issued[t] = issued{space, s.Clock.Now().Add(tokenLife)}
	_ = json.NewEncoder(w).Encode(object{"status": object{"token": t}})
}

// Issued is how many tokens of owners the server gave.
func (s *Server) Issued() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.issued)
}
