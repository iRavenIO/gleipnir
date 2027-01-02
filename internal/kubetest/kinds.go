package kubetest

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// A path that is not one of ConfigMaps is that of an object of another kind. The rules of a kind itself are not held here.

// Set puts an object where path says, as somebody else in the cluster does. A nil object is gone.
func (s *Server) Set(path string, o map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o == nil {
		delete(s.objects, path)
		return
	}
	s.stamp(o)
	s.objects[path] = o
}

// Read gives a copy of the object at a path, or nil.
func (s *Server) Read(path string) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[path]
	if !ok {
		return nil
	}
	return copied(o)
}

func copied(o object) object {
	b, _ := json.Marshal(o)
	out := object{}
	_ = json.Unmarshal(b, &out)
	return out
}

func (s *Server) stamp(o object) {
	s.version++
	m, ok := o["metadata"].(object)
	if !ok {
		m = object{}
		o["metadata"] = m
	}
	m["resourceVersion"] = strconv.Itoa(s.version)
	if m["uid"] == nil {
		m["uid"] = "uid-" + strconv.Itoa(s.version)
		m["creationTimestamp"] = s.Clock.Now().UTC().Format(time.RFC3339)
	}
}

func (s *Server) kinds(w http.ResponseWriter, r *http.Request) {
	path, state := strings.CutSuffix(r.URL.Path, "/status")
	var in object
	if r.Method != "GET" && json.NewDecoder(r.Body).Decode(&in) != nil {
		fail(w, http.StatusBadRequest, "BadRequest")
		return
	}
	if r.Method == "POST" {
		path += "/" + metaOf(in)["name"].(string)
		if s.objects[path] != nil {
			fail(w, http.StatusConflict, "AlreadyExists")
			return
		}
		delete(in, "status")
		s.stamp(in)
		s.objects[path] = in
		_ = json.NewEncoder(w).Encode(in)
		return
	}
	if r.Method == "GET" && s.objects[path] == nil && plural(path) {
		items := []object{}
		for _, n := range s.names() {
			if strings.HasPrefix(n, path+"/") || inAll(n, path) {
				items = append(items, s.objects[n])
			}
		}
		_ = json.NewEncoder(w).Encode(object{"metadata": object{}, "items": items})
		return
	}
	was := s.objects[path]
	if was == nil {
		fail(w, http.StatusNotFound, "NotFound")
		return
	}
	switch r.Method {
	case "GET":
		_ = json.NewEncoder(w).Encode(was)
	case "PATCH":
		if r.Header.Get("Content-Type") != "application/merge-patch+json" {
			fail(w, http.StatusUnsupportedMediaType, "UnsupportedMediaType")
			return
		}
		if m, ok := in["metadata"].(object); ok && m["resourceVersion"] != nil && m["resourceVersion"] != metaOf(was)["resourceVersion"] {
			fail(w, http.StatusConflict, "Conflict")
			return
		}
		next := copied(was)
		for _, field := range []string{"spec", "status", "data"} {
			if change, ok := in[field].(object); ok && (field == "status") == state {
				part, _ := next[field].(object)
				if part == nil {
					part = object{}
				}
				merge(part, change)
				next[field] = part
			}
		}
		s.stamp(next)
		s.objects[path] = next
		_ = json.NewEncoder(w).Encode(next)
	case "DELETE":
		if p, ok := in["preconditions"].(object); ok && p["uid"] != metaOf(was)["uid"] {
			fail(w, http.StatusConflict, "Conflict")
			return
		}
		if f, _ := metaOf(was)["finalizers"].([]any); len(f) > 0 {
			metaOf(was)["deletionTimestamp"] = s.Clock.Now().UTC().Format(time.RFC3339)
		} else {
			delete(s.objects, path)
		}
		_ = json.NewEncoder(w).Encode(object{"kind": "Status", "status": "Success"})
	default:
		fail(w, http.StatusMethodNotAllowed, "MethodNotAllowed")
	}
}

// plural tells whether a path ends with the name of a kind, in a namespace or in none.
func plural(path string) bool {
	parts := strings.Split(strings.Replace(path, "/api/", "/apis/core/", 1), "/")
	return len(parts) == 5 || len(parts) == 7 && parts[4] == "namespaces"
}

// inAll tells whether an object in a namespace is one of those that the path of a kind without a namespace names.
func inAll(name, path string) bool {
	version, kind := path[:strings.LastIndex(path, "/")], path[strings.LastIndex(path, "/")+1:]
	rest, ok := strings.CutPrefix(name, version+"/namespaces/")
	parts := strings.Split(rest, "/")
	return ok && len(parts) == 3 && parts[1] == kind
}

func merge(into, change object) {
	for k, v := range change {
		part, ok := v.(object)
		was, there := into[k].(object)
		switch {
		case v == nil:
			delete(into, k)
		case ok && there:
			merge(was, part)
		default:
			into[k] = v
		}
	}
}
