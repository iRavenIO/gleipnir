package controller

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/logx"
	release "github.com/iRavenIO/odin/pkg/version"
)

// MemberName is the name of the one object that shows the member of a cluster.
const MemberName = "gleipnir"

// The alarms of a member. With each of them the log stays as it was.
const (
	AlarmNotSigned  = "The installation named a round that no administrator signed."
	AlarmRefused    = "The installation gave a change of the members that is not signed by an administrator, or that breaks a rule."
	AlarmWentBack   = "The installation gave fewer changes of the members than it gave before."
	AlarmNotVoter   = "A signed change gives the vote to another member."
	AlarmOlderRound = "The signed changes name a round that is older than the one of the log here."
)

// alarmOf says what is wrong with an answer. A call without an answer is no alarm, and leaves the one that stands.
func (c *Controller) alarmOf(err error) string {
	switch {
	case c.API.failed:
		return c.alarm
	case errors.Is(err, members.ErrWentBack):
		return AlarmWentBack
	case err != nil:
		return AlarmRefused
	}
	return ""
}

// Member shows a cluster to its administrators. They write the specification, and the controller the state.
type Member struct {
	Meta   kube.Meta   `json:"metadata"`
	Spec   MemberSpec  `json:"spec"`
	Status MemberState `json:"status"`
}

type MemberSpec struct {
	// Address is where other clusters reach this one. It may be empty, and it is part of what the join signs.
	Address string `json:"address,omitempty"`
	// Tags are what the administrators of the cluster say of it. An installation takes none of them without its own administrator.
	Tags []string `json:"tags,omitempty"`
	// Drain says that no new run is to come here.
	Drain bool `json:"drain,omitempty"`
}

type MemberState struct {
	ID string `json:"id,omitempty"`
	// Fingerprint is what an administrator compares before the member is confirmed.
	Fingerprint string `json:"fingerprint,omitempty"`
	Version     string `json:"version,omitempty"`
	// Tags are those that the controller measured.
	Tags        []string   `json:"tags"`
	LastContact *time.Time `json:"lastContact,omitempty"`
	Round       uint64     `json:"round,omitempty"`
	Leads       bool       `json:"leads"`
	WentBack    bool       `json:"went_back"`
	Alarm       string     `json:"alarm"`
	// Missing names what the last check of the place found missing, so that no run comes here.
	Missing []string `json:"missing"`
	// LeaderAnswered is when the last report was sent that a leader answered. Patience is how many seconds after it the runs here end, and
	// PatienceHeard the newest value that a leader gave. The next copy goes on from them.
	LeaderAnswered *time.Time `json:"leaderAnswered,omitempty"`
	Patience       int64      `json:"patience,omitempty"`
	PatienceHeard  int64      `json:"patienceHeard,omitempty"`
}

// look reads what the administrators of the cluster want, and measures the tags.
func (c *Controller) look(ctx context.Context) error {
	if c.Home == "" {
		return nil
	}
	var m Member
	if err := c.Work.Kube.GetKind(ctx, Members, c.Home, MemberName, &m); err != nil {
		return err
	}
	c.drain, c.shown = m.Spec.Drain, m.Status
	if c.patience.answered.IsZero() && m.Status.LeaderAnswered != nil {
		c.patience.answered = *m.Status.LeaderAnswered
		c.patience.inUse, c.patience.heard = time.Duration(m.Status.Patience)*time.Second, time.Duration(m.Status.PatienceHeard)*time.Second
	}
	p, err := c.Work.policy(ctx)
	if err != nil {
		return err
	}
	c.most, c.API.tags, c.API.images = p.Status.MaxRuns, nil, p.images()
	for level, base := range baseLevels {
		if slices.Contains(p.Status.Levels, base) {
			c.API.tags = append(c.API.tags, members.OwnTags+"level="+level)
		}
	}
	if c.checked != nil {
		c.API.tags = append(c.API.tags, members.OwnTags+"store="+c.checked.Store)
	}
	slices.Sort(c.API.tags)
	return nil
}

// show writes the state of the member when it is another one, or when the last contact is a while ago.
func (c *Controller) show(ctx context.Context) error {
	if c.Home == "" {
		return nil
	}
	next := c.shown
	next.ID, next.Version, next.Tags, next.WentBack, next.Alarm = c.Member, release.Release, c.API.tags, c.wentBack, c.alarm
	next.Round, next.Leads = 0, false
	next.Missing = []string{}
	if c.checked != nil {
		next.Missing = append(next.Missing, c.checked.Refused()...)
	}
	if c.log != nil {
		next.Round, next.Leads = c.log.Round(), c.log.IsLeader()
	}
	if at := c.contact.UTC().Truncate(time.Second); !c.contact.IsZero() && (next.LastContact == nil || at.Sub(*next.LastContact) >= callEvery) {
		next.LastContact = &at
	}
	if at := c.patience.answered.UTC().Truncate(time.Second); !c.patience.answered.IsZero() && (next.LeaderAnswered == nil || at.Sub(*next.LeaderAnswered) >= callEvery) {
		next.LeaderAnswered = &at
	}
	next.Patience, next.PatienceHeard = int64(c.patience.inUse/time.Second), int64(c.patience.heard/time.Second)
	if reflect.DeepEqual(next, c.shown) {
		return nil
	}
	if next.Alarm != "" && next.Alarm != c.shown.Alarm {
		logx.Event(ctx, "controller.alarm", logx.ErrorKind("members"))
	}
	return sayMember(ctx, c.Work.Kube, c.Home, next)
}

func sayMember(ctx context.Context, k *kube.Client, namespace string, next MemberState) error {
	return k.PatchKind(ctx, Members, namespace, MemberName, true, map[string]any{"status": next}, nil)
}
