package place

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// State is what a check found in one line.
type State string

const (
	OK         State = "ok"
	Missing    State = "missing"
	NotChecked State = "not checked"
)

// Line is one thing that was checked. Say is one sentence: what was found, or what to do.
type Line struct {
	Name  string `json:"name"`
	State State  `json:"state"`
	Say   string `json:"say"`
	// Refuses says that no run is sent here while the line is missing.
	Refuses bool `json:"refuses,omitempty"`
	// Warning says that an administrator should read the line although nothing is missing.
	Warning bool `json:"warning,omitempty"`
}

// The stores that the database of a cluster can have.
const (
	StoreEtcd       = "etcd"
	StoreKineSQLite = "kine-sqlite"
	StoreKineOther  = "kine-other"
	StoreUnknown    = "unknown"
)

// Check is the result of looking at a place.
type Check struct {
	At time.Time `json:"at"`
	// Levels are what the place has, and SeparateNodes says that a box and its gateway get nodes of their own.
	Levels        []string `json:"levels"`
	SeparateNodes bool     `json:"separate_nodes"`
	Store         string   `json:"store"`
	Lines         []Line   `json:"lines"`
}

// Refused names the lines for which no run is sent to the place.
func (c Check) Refused() []string {
	var out []string
	for _, l := range c.Lines {
		if l.State == Missing && l.Refuses && !slices.Contains(out, l.Name) {
			out = append(out, l.Name)
		}
	}
	return out
}

// mostSay is how many bytes of a line go to the installation, which takes 16 KiB for the whole.
const mostSay = 600

// Short gives the check with lines that are not too long to send.
func (c Check) Short() Check {
	c.Lines = slices.Clone(c.Lines)
	for i, l := range c.Lines {
		if len(l.Say) > mostSay {
			c.Lines[i].Say = strings.ToValidUTF8(l.Say[:mostSay], "") + " ... `gleipnir check-place` says all of it."
		}
	}
	return c
}

// Ready tells whether runs can be sent to a place that said this of its last check. One that said nothing is ready: an older controller does
// not check.
func Ready(said string) bool {
	var c Check
	return said == "" || json.Unmarshal([]byte(said), &c) == nil && len(c.Refused()) == 0
}
