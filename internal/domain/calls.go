package domain

// Calls are calls that left a run in one minute and that have all else in common.
type Calls struct {
	// Minute is the one in which they ended, counted since 1970.
	Minute int64 `json:"minute"`
	// Host is empty for refused calls, and for the hosts of a minute that had too many.
	Host string `json:"host,omitempty"`
	// Refused says that the gateway let none of them out, and Rule is the one that decided, when it has a name.
	Refused bool   `json:"refused,omitempty"`
	Rule    string `json:"rule,omitempty"`
	Count   int64  `json:"count"`
	// Failed is how many of them had no answer, or an answer that is an error.
	Failed int64 `json:"failed,omitempty"`
	Up     int64 `json:"bytes_up,omitempty"`
	Down   int64 `json:"bytes_down,omitempty"`
}

const (
	// MostCalls is how many Calls a member brings at once.
	MostCalls = 500
	// MostHost and MostRule are the longest names.
	MostHost, MostRule = 253, 128
)

// Valid tells whether a member may say this. latest is the last minute that can have passed.
func (c Calls) Valid(latest int64) bool {
	most := int64(1) << 53
	return c.Minute > 0 && c.Minute <= latest && len(c.Host) <= MostHost && len(c.Rule) <= MostRule && plain(c.Host) && plain(c.Rule) &&
		c.Count > 0 && c.Count < most && c.Failed >= 0 && c.Failed <= c.Count && c.Up >= 0 && c.Up < most && c.Down >= 0 && c.Down < most &&
		(!c.Refused || c.Host == "" && c.Failed == 0)
}

// CallName gives the name of a host or a rule, or nothing for one that Valid refuses. A program can write any host into a request.
func CallName(name string, most int) string {
	if len(name) > most || !plain(name) {
		return ""
	}
	return name
}

// plain tells whether a name has visible characters of ASCII only.
func plain(name string) bool {
	for _, c := range []byte(name) {
		if c <= ' ' || c > '~' {
			return false
		}
	}
	return true
}
