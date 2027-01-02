package domain

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Key is a key that a run is given with its create, for that run alone: where it may go, and never its value. The gateway of the run
// adds the value to one header of the calls to one host. The program has a placeholder in a variable.
type Key struct {
	Name string `json:"name"`
	// Variable is the one of the program that holds the placeholder.
	Variable string   `json:"variable"`
	Host     string   `json:"host"`
	Header   string   `json:"header"`
	Prefix   string   `json:"prefix"`
	Methods  []string `json:"methods"`
	Paths    []string `json:"paths"`
}

// GivenKey is a key in a create. A run that starts a run gives only names of its own keys, and has no value of them.
type GivenKey struct {
	Key
	Value string `json:"value"`
}

const (
	mostKeys  = 8
	mostPaths = 64

	defaultHeader = "authorization"
	defaultPrefix = "Bearer "
	// reservedKey and reservedVariable are those of the credential for the installation.
	reservedKey      = "installation"
	reservedVariable = "ODIN_TOKEN"
)

var (
	keyNameForm  = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	variableForm = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
	hostForm     = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)
	headerForm   = regexp.MustCompile(`^[a-z0-9-]{1,64}$`)
	prefixForm   = regexp.MustCompile(`^[ -z|~]{0,32}$`)
	valueForm    = regexp.MustCompile(`^[!-~]+$`)
	pathForm     = regexp.MustCompile(`^/((\*|[!-)+-.0-~]+)/)*(\*\*?|[!-)+-.0-~]+)?$`)
	keyMethods   = []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
	// closedHeaders are those that say how a call goes. The gateway takes them out or writes them itself.
	closedHeaders = []string{"host", "connection", "content-length", "transfer-encoding", "te", "trailer", "upgrade", "expect", "keep-alive",
		"proxy-connection", "proxy-authenticate", "proxy-authorization"}
)

// filled gives a key with the usual header and prefix, and the usual methods, where it names none. Only the usual header has a prefix.
func (k GivenKey) filled() GivenKey {
	if k.Header == "" {
		k.Header = defaultHeader
	}
	if k.Header == defaultHeader && k.Prefix == "" {
		k.Prefix = defaultPrefix
	}
	if len(k.Methods) == 0 {
		k.Methods = []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}
	}
	return k
}

func (k GivenKey) check() string {
	switch {
	case !hostForm.MatchString(k.Host) || len(k.Host) > 253 || strings.HasSuffix(k.Host, ".localhost"):
		return "host"
	case !headerForm.MatchString(k.Header) || slices.Contains(closedHeaders, k.Header):
		return "header"
	case !prefixForm.MatchString(k.Prefix):
		return "prefix"
	case slices.ContainsFunc(k.Methods, func(m string) bool { return !slices.Contains(keyMethods, m) }):
		return "methods"
	case len(k.Paths) < 1 || len(k.Paths) > mostPaths || slices.ContainsFunc(k.Paths, func(p string) bool { return len(p) > 1024 || !pathForm.MatchString(p) }):
		return "paths"
	case len(k.Value) < 8 || len(k.Value) > 16384 || !valueForm.MatchString(k.Value):
		return "value"
	}
	return ""
}

// checkKeys gives the first field of the keys that is not allowed, or an empty string. It fills in what they leave out. Those of a child
// have a name, and a variable if it is to be another one than that of its parent.
func checkKeys(keys []GivenKey, child bool) string {
	if len(keys) > mostKeys {
		return "keys"
	}
	names, variables, hosts := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for i, k := range keys {
		at := func(field string) string { return fmt.Sprintf("keys[%d].%s", i, field) }
		if !keyNameForm.MatchString(k.Name) || k.Name == reservedKey || names[k.Name] {
			return at("name")
		}
		if !(child && k.Variable == "") && (!variableForm.MatchString(k.Variable) || k.Variable == reservedVariable || variables[k.Variable]) {
			return at("variable")
		}
		names[k.Name], variables[k.Variable] = true, k.Variable != ""
		if child {
			if field := k.beyondName(); field != "" {
				return at(field)
			}
			continue
		}
		k = k.filled()
		if field := k.check(); field != "" {
			return at(field)
		}
		// The gateway puts one key into a call to a host.
		if hosts[k.Host] {
			return at("host")
		}
		hosts[k.Host] = true
		keys[i] = k
	}
	return ""
}

// beyondName gives the first field that only the run has to say that gives the value.
func (k GivenKey) beyondName() string {
	switch {
	case k.Host != "":
		return "host"
	case k.Header != "":
		return "header"
	case k.Prefix != "":
		return "prefix"
	case len(k.Methods) > 0:
		return "methods"
	case len(k.Paths) > 0:
		return "paths"
	case k.Value != "":
		return "value"
	}
	return ""
}

// PassOn gives the keys that a child asks for by name, as its parent has them, or the first field that the parent cannot give. A child so
// never reaches a host, a path or a method that its parent does not.
func (r Run) PassOn(asked []GivenKey) (out []Key, field string) {
	variables := map[string]bool{}
	for i, a := range asked {
		at := slices.IndexFunc(r.Keys, func(k Key) bool { return k.Name == a.Name })
		if at < 0 {
			return nil, fmt.Sprintf("keys[%d].name", i)
		}
		k := r.Keys[at]
		if a.Variable != "" {
			k.Variable = a.Variable
		}
		if variables[k.Variable] {
			return nil, fmt.Sprintf("keys[%d].variable", i)
		}
		variables[k.Variable] = true
		out = append(out, k)
	}
	return out, ""
}
