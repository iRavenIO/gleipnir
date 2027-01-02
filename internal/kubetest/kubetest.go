// Package kubetest is for tests only: an API server that holds ConfigMaps and objects of other kinds, and pods whose way to it can fail.
package kubetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/clock"
)

const token = "a token for tests"

type object = map[string]any

// Server answers as the API server of a cluster does for ConfigMaps in one namespace.
type Server struct {
	// Clock gives the time that a new object gets.
	Clock clock.Clock

	url     string
	mu      sync.Mutex
	version int
	objects map[string]object
	// issued are the tokens of owners, with the namespace of each and its end.
	issued map[string]issued
}

func New(t testing.TB, c clock.Clock) *Server {
	t.Helper()
	s := &Server{Clock: c, objects: map[string]object{}, issued: map[string]issued{}}
	web := httptest.NewServer(s)
	t.Cleanup(web.Close)
	s.url = web.URL
	return s
}

// Names gives those of all objects, in order.
func (s *Server) Names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.names()
}

func (s *Server) names() []string {
	out := []string{}
	for n := range s.objects {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

func fail(w http.ResponseWriter, status int, reason string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(object{"kind": "Status", "reason": reason, "code": status})
}

func metaOf(o object) object { return o["metadata"].(object) }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if status, reason := s.may(r); status != http.StatusOK {
		fail(w, status, reason)
		return
	}
	if space, ok := ofToken(r.URL.Path); ok && r.Method == "POST" {
		s.issue(w, space)
		return
	}
	if !strings.Contains(r.URL.Path, "/configmaps") {
		s.kinds(w, r)
		return
	}
	name, ok := strings.CutPrefix(r.URL.Path, "/api/v1/namespaces/test/configmaps")
	name = strings.TrimPrefix(name, "/")
	if !ok && r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/configmaps") {
		// So does a real one for a namespace that is not there.
		_ = json.NewEncoder(w).Encode(object{"metadata": object{}, "items": []object{}})
		return
	}
	if !ok {
		fail(w, http.StatusNotFound, "NotFound")
		return
	}
	var in object
	if r.Method != "GET" {
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			fail(w, http.StatusBadRequest, "BadRequest")
			return
		}
	}
	was, there := s.objects[name]
	if name != "" && !there {
		fail(w, http.StatusNotFound, "NotFound")
		return
	}
	switch r.Method {
	case "GET":
		if name != "" {
			_ = json.NewEncoder(w).Encode(was)
			return
		}
		s.list(w, r)
	case "POST":
		m := metaOf(in)
		name = m["name"].(string)
		if _, there := s.objects[name]; there {
			fail(w, http.StatusConflict, "AlreadyExists")
			return
		}
		m["creationTimestamp"] = s.Clock.Now().UTC().Format(time.RFC3339)
		s.keep(w, name, in)
	case "PUT":
		m := metaOf(in)
		if was["immutable"] == true {
			fail(w, http.StatusUnprocessableEntity, "Invalid")
			return
		}
		if v := m["resourceVersion"]; v != nil && v != metaOf(was)["resourceVersion"] {
			fail(w, http.StatusConflict, "Conflict")
			return
		}
		m["creationTimestamp"] = metaOf(was)["creationTimestamp"]
		s.keep(w, name, in)
	case "DELETE":
		if p, ok := in["preconditions"].(object); ok && p["resourceVersion"] != metaOf(was)["resourceVersion"] {
			fail(w, http.StatusConflict, "Conflict")
			return
		}
		delete(s.objects, name)
		_ = json.NewEncoder(w).Encode(object{"kind": "Status", "status": "Success"})
	default:
		fail(w, http.StatusMethodNotAllowed, "MethodNotAllowed")
	}
}

func (s *Server) keep(w http.ResponseWriter, name string, o object) {
	if b, _ := json.Marshal(o["binaryData"]); len(b)*3/4 > 1<<20 {
		fail(w, http.StatusUnprocessableEntity, "Invalid")
		return
	}
	s.version++
	metaOf(o)["resourceVersion"] = strconv.Itoa(s.version)
	s.objects[name] = o
	_ = json.NewEncoder(w).Encode(o)
}

// list gives pages of three, so that every test of a list meets more than one.
func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	label, value, _ := strings.Cut(q.Get("labelSelector"), "=")
	items, next := []object{}, ""
	for _, n := range s.names() {
		m := metaOf(s.objects[n])
		if n <= q.Get("continue") || m["labels"].(object)[label] != value {
			continue
		}
		if len(items) == 3 {
			next = metaOf(items[2])["name"].(string)
			break
		}
		items = append(items, object{"metadata": m})
	}
	_ = json.NewEncoder(w).Encode(object{"metadata": object{"continue": next}, "items": items})
}

// Pod is one process with a way of its own to the API server.
type Pod struct {
	*kube.Client

	mu sync.Mutex
	// left is how many writes still arrive, and lost says that the last of them has its effect but no answer. Behind it the pod is dead.
	left int
	lost bool
	// before is called ahead of every call.
	before func(r *http.Request)
	writes int
	// deaf says that every other write has its effect but no answer.
	deaf bool
	// held gets the next write, which has no answer.
	held chan *http.Request
}

var errCut = errors.New("the connection is gone")

// Pod starts one that works.
func (s *Server) Pod() *Pod {
	p := &Pod{left: -1}
	p.Client = &kube.Client{Server: s.url, Namespace: "test", HTTP: &http.Client{Transport: p}, Token: func() (string, error) { return token, nil }}
	return p
}

// Dies lets the pod make n more writes. With lost, the write behind them arrives too, but its answer does not.
func (p *Pod) Dies(n int, lost bool) *Pod {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.left, p.lost = n, lost
	return p
}

// Before is called ahead of every call from now on.
func (p *Pod) Before(do func(r *http.Request)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.before = do
}

// Deaf lets every other write arrive without an answer from now on. The pod lives.
func (p *Pod) Deaf() *Pod {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deaf = true
	return p
}

// Hold keeps the next write on its way, without an answer. It arrives when the function that Hold gives is called.
func (p *Pod) Hold() (arrive func() (status int)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	held := make(chan *http.Request, 1)
	p.held = held
	return func() int {
		res, err := http.DefaultTransport.RoundTrip(<-held)
		if err != nil {
			return 0
		}
		_ = res.Body.Close()
		return res.StatusCode
	}
}

// Writes counts the calls that write.
func (p *Pod) Writes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.writes
}

func (p *Pod) RoundTrip(r *http.Request) (*http.Response, error) {
	p.mu.Lock()
	dead, cut := p.left == 0 && !p.lost, false
	if r.Method != "GET" && !dead {
		p.writes++
		switch {
		case p.left > 0:
			p.left--
		case p.left == 0:
			p.lost, cut = false, true
		case p.deaf:
			cut = p.writes%2 == 1
		}
	}
	before, held := p.before, p.held
	if r.Method != "GET" {
		p.held = nil
	}
	p.mu.Unlock()
	if dead {
		return nil, errCut
	}
	if before != nil {
		before(r)
	}
	r = r.Clone(context.WithoutCancel(r.Context()))
	if held != nil && r.Method != "GET" {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		held <- r
		return nil, errCut
	}
	res, err := http.DefaultTransport.RoundTrip(r)
	if cut && err == nil {
		_ = res.Body.Close()
		return nil, errCut
	}
	return res, err
}
