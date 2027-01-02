package domain

import (
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
)

func init() {
	errs.Register("origin_not_allowed", 403, "Only a key that is named in the settings can give an origin.")
	errs.Register("origin_too_old", 409, "This origin is older than eight days.")
	errs.Register("origin_too_early", 409, "The time of this origin has not come.")
	errs.Register("origin_closed", 409, "No run can begin for this origin any more.")
}

const (
	// originFor is how long after the time in its id an origin can begin a run. It is shorter than ClosedFor, so no create finds
	// an origin whose closing was forgotten.
	originFor = 8 * 24 * time.Hour
	// originAhead is how far the clock of the program may be ahead.
	originAhead = 10 * time.Minute
	// ClosedFor is how long a closed origin is kept.
	ClosedFor = 30 * 24 * time.Hour
	// mostWord is how many bytes each text of an origin may have.
	mostWord = 200
)

// Origin says for what a program starts a run. One origin gives one run.
type Origin struct {
	// Product is the name of the program. A program never sends it.
	Product     string `json:"product,omitempty"`
	ID          string `json:"id"`
	Schedule    string `json:"schedule,omitempty"`
	Version     int64  `json:"version,omitempty"`
	ConfirmedBy string `json:"confirmed_by,omitempty"`
	WhatSHA256  string `json:"what_sha256,omitempty"`
}

// Check returns the first field that is not allowed, or an empty string.
func (o Origin) Check() string {
	switch _, err := ids.Time(o.ID); {
	case o.Product != "":
		return "origin.product"
	case err != nil || len(o.ID) > mostWord:
		return "origin.id"
	case len(o.Schedule) > mostWord:
		return "origin.schedule"
	case o.Version < 0:
		return "origin.version"
	case len(o.ConfirmedBy) > mostWord:
		return "origin.confirmed_by"
	case o.WhatSHA256 != "" && !digestForm.MatchString(o.WhatSHA256):
		return "origin.what_sha256"
	}
	return ""
}

// NotEarly refuses an origin whose time has not come. Its id was checked before.
func (o Origin) NotEarly(now time.Time) error {
	if at, _ := ids.Time(o.ID); at.Sub(now) > originAhead {
		return errs.New("origin_too_early")
	}
	return nil
}

// MayBegin refuses an origin that can begin no run at this time. Its id was checked before.
func (o Origin) MayBegin(now time.Time) error {
	if at, _ := ids.Time(o.ID); now.Sub(at) > originFor {
		return errs.New("origin_too_old")
	}
	return o.NotEarly(now)
}
