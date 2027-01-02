package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/members"
	placecheck "github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	// lookEvery is the time between two turns, and callEvery between two calls that change nothing: for the changes of the members, and for the
	// state of a run.
	lookEvery = 2 * time.Second
	callEvery = 20 * time.Second
	// makeWithin is how long after the fetch of its needs a run may be made.
	makeWithin = 10 * time.Minute
	// againAfter is the time until a call for the changes is made again when it failed.
	againAfter = 5 * time.Second
	// keepAssignment is how long an assignment and its run are kept after the end.
	keepAssignment = time.Hour
	mostCause      = 2048
	// restFor is how long the place of a run is not given away after its end. The base counts a run until it has begun to remove what is left of it.
	restFor = 10 * time.Second
	// checkEvery is the time between two looks at the place, and checkAgain after one that refused it.
	checkEvery = time.Hour
	checkAgain = 5 * time.Minute
)

// ErrOver says that this copy must end: another one keeps the log, or nobody knows what the last write did. The next copy goes on from the objects.
var ErrOver = errors.New("controller: another copy keeps the log")

// Controller speaks for one cluster. As leader it takes runs in, writes them into the log and places them. As member it makes the runs that
// the log placed here. In this version the cluster is its own leader.
type Controller struct {
	// Member is the id that the installation gave at the join.
	Member string
	API    *Installation
	Work   *Work
	// Trust is what the word of the join said.
	Trust members.Trust
	// Stores opens the objects that keep the log of a round or of an older one.
	Stores func(ctx context.Context, round uint64) (placement.Stores, error)
	// Room is how many runs may live here at once.
	Room int
	// Home is the namespace of the object that shows this member. Without it nothing is shown.
	Home string
	// Remember keeps what the newest list says, so that no later start takes an older one.
	Remember func(ctx context.Context, l members.List) error
	// Standing is what an earlier start remembered of the list. It counts until the installation gives the list itself.
	Standing Standing
	// Patience is how long the members go on without a leader, or 0 for the usual value.
	Patience time.Duration
	// Check looks at the cluster. It takes a while. Until its first result, and after one that refuses the place, no run is taken in. Nil: nobody looks.
	Check func(ctx context.Context) placecheck.Check

	checking  chan placecheck.Check
	checked   *placecheck.Check
	checkedAt time.Time

	directory *members.Directory
	list      *members.List
	patience  patience
	reported  time.Time
	leading   *leading
	// ask brings a report to the leader of another cluster. Without it the leader is in this process.
	ask    func(ctx context.Context, r Report) (Answer, error)
	called time.Time
	log    *placement.Log
	// compared is the term in which the log was held against what the installation has, and heard the last answer to the leader.
	compared uint64
	heard    time.Time
	// wentBack says that the log lost entries. Nothing is placed before a new round.
	wentBack bool
	told     map[string]telling
	// alarm is why the last answer about the members was not taken, and drain says that no new run is wanted here.
	alarm      string
	drain      bool
	remembered int64
	contact    time.Time
	shown      MemberState
	// others is how many runs of older rounds still live here, resting how many ended a moment ago, and most how many the base lets live.
	others, resting, most int
}

// telling is what the installation was told last of a run.
type telling struct {
	state State
	// made says that the run has its object.
	made bool
	at   time.Time
}

// Run works until ctx ends. Runs go on without the controller.
func (c *Controller) Run(ctx context.Context) error {
	defer c.Close()
	t := time.NewTicker(lookEvery)
	defer t.Stop()
	for {
		if err := c.Turn(ctx); errors.Is(err, ErrOver) {
			return err
		} else if err != nil && ctx.Err() == nil {
			logx.Event(ctx, "controller.turn_failed", logx.ErrorKind(kindOf(err)))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// inspect takes the result of a look at the place, and begins the next look when it is time. The work goes on meanwhile.
func (c *Controller) inspect(ctx context.Context) {
	if c.Check == nil {
		return
	}
	select {
	case r := <-c.checking:
		c.checking, c.checked, c.API.check = nil, &r, r.Short()
		for _, name := range r.Refused() {
			logx.Event(ctx, "controller.place_not_ready", logx.ErrorKind(logx.Word(strings.ReplaceAll(strings.ToLower(name), " ", "_"))))
		}
	default:
	}
	every := checkEvery
	if c.checked != nil && c.checked.Refused() != nil {
		every = checkAgain
	}
	now := c.Work.Clock.Now()
	if c.checking != nil || c.checked != nil && now.Sub(c.checkedAt) < every {
		return
	}
	done := make(chan placecheck.Check, 1)
	c.checking, c.checkedAt = done, now
	go func() { done <- c.Check(ctx) }()
}

// kindOf names a fault without what it says.
func kindOf(err error) logx.Word {
	switch {
	case errors.Is(err, kube.ErrRefused):
		return "cluster_refused"
	case errors.Is(err, kube.ErrDoubt):
		return "cluster"
	}
	return "installation"
}

// Close ends the log. The runs of the cluster go on.
func (c *Controller) Close() {
	if c.log != nil {
		c.log.Close()
		c.log = nil
	}
}

// Turn does once all that is to be done. What fails is done again in the next turn, and keeps nothing else from being done.
func (c *Controller) Turn(ctx context.Context) error {
	c.inspect(ctx)
	failed := c.look(ctx)
	if err := c.listen(ctx); err != nil {
		if errors.Is(err, ErrOver) {
			return err
		}
		failed = errors.Join(failed, err)
	}
	if c.log != nil && c.log.IsLeader() {
		err := c.leads().watch(c.Work.Clock.Now(), c.Member, c.awaited())
		if err == nil {
			err = c.lead(ctx)
		}
		if errors.Is(err, placement.ErrDoubt) {
			return ErrOver
		}
		failed = errors.Join(failed, err)
	}
	err := c.work(ctx)
	if errors.Is(err, placement.ErrDoubt) {
		return ErrOver
	}
	return errors.Join(failed, err, c.show(ctx))
}

// listen fetches the signed changes and keeps the log in the round that they name.
func (c *Controller) listen(ctx context.Context) error {
	if c.log != nil {
		select {
		case <-c.log.Lost():
			return ErrOver
		default:
		}
	}
	now := c.Work.Clock.Now()
	if now.Sub(c.called) < callEvery {
		return nil
	}
	c.called = now
	if err := c.follow(ctx, now); err != nil {
		c.called = now.Add(againAfter - callEvery)
		return err
	}
	return nil
}

// follow takes the newest list, and begins a log when it names a new round.
func (c *Controller) follow(ctx context.Context, now time.Time) error {
	if c.directory == nil {
		c.directory = &members.Directory{Trust: c.Trust, From: c.API}
	}
	if c.log != nil {
		c.API.round, c.API.term = int64(c.log.Round()), int64(c.log.Term())
	}
	// A change counts only when its signature, its version and its round fit what is known here. The round of the answer is not even read.
	list, err := c.directory.List(ctx)
	if c.alarm = c.alarmOf(err); err != nil {
		if c.log == nil && c.list == nil && c.Standing.Alone && c.API.failed && code(err) == "" {
			// The only voter needs nobody to lead. What its log holds goes on.
			return errors.Join(err, c.open(ctx, c.Standing.Round))
		}
		return err
	}
	c.contact, c.list = now, &list
	if c.API.named > list.Round {
		c.alarm = AlarmNotSigned
	}
	if c.Remember != nil && list.Version > c.remembered {
		if err := c.Remember(ctx, list); err != nil {
			return err
		}
		c.remembered = list.Version
	}
	round := uint64(list.Round)
	if c.log != nil && c.log.Round() >= round {
		return nil
	}
	if me, ok := list.Confirmed(c.Member); !ok || !me.Vote {
		if c.log != nil {
			c.alarm = AlarmNotVoter
		}
		return nil
	}
	return c.open(ctx, round)
}

// awaited are the members whose word about the patience counts, or none while the list is not known.
func (c *Controller) awaited() (all []string) {
	if c.list == nil {
		return nil
	}
	for id := range c.list.Members {
		if _, ok := c.list.Confirmed(id); ok {
			all = append(all, id)
		}
	}
	return all
}

// open begins the log of a round.
func (c *Controller) open(ctx context.Context, round uint64) error {
	c.Close()
	stores, err := c.Stores(ctx, round)
	if err != nil {
		return err
	}
	l, err := placement.Open(stores, c.Member, round)
	if errors.Is(err, raftstore.ErrRound) {
		c.alarm = AlarmOlderRound
	}
	if err != nil {
		return err
	}
	c.log, c.compared, c.wentBack = l, 0, false
	go func() {
		// What is committed is read from Items.
		for range l.Committed() {
		}
	}()
	return nil
}

func (c *Controller) words() leader {
	return leader{Protocol: members.Protocol, Round: int64(c.log.Round()), Term: int64(c.log.Term()), Seen: c.log.Seen()}
}

func (c *Controller) placedOf(i placement.Item) placed {
	return placed{Run: i.ID, Member: i.Member, Number: c.log.Number(i).String()}
}

// lead is the turn of a leader.
func (c *Controller) lead(ctx context.Context) error {
	if c.wentBack {
		return nil
	}
	room := c.room()
	// A cluster without room takes nothing. It asks all the same, or it would not learn that the database of the installation was put back.
	if c.compared != c.log.Term() || room <= 0 && c.Work.Clock.Now().Sub(c.heard) >= callEvery {
		if err := c.compare(ctx); err != nil || c.wentBack {
			if err != nil && !errors.Is(err, placement.ErrDoubt) && code(err) == "" {
				// The installation is away. A place is given all the same, and no run is made before the installation knows of it.
				return errors.Join(err, c.assign())
			}
			return err
		}
	}
	var failed error
	if room > 0 {
		out, err := c.API.take(ctx, c.words(), room)
		if err == nil {
			c.heard = c.Work.Clock.Now()
			err = c.takeIn(out)
		}
		if err != nil {
			failed = c.refused(ctx, err)
		}
	}
	for _, i := range c.log.Items() {
		if c.wentBack || errors.Is(failed, placement.ErrDoubt) {
			break
		}
		failed = errors.Join(failed, c.bring(ctx, i))
	}
	return failed
}

// assign gives a place to every run of the log that has none.
func (c *Controller) assign() error {
	for _, i := range c.log.Items() {
		if i.State == "" {
			if _, err := c.give(&i); err != nil {
				return err
			}
		}
	}
	return nil
}

// places is how many runs may live here: what was set, and never more than the base lets live.
func (c *Controller) places() int {
	if c.most > 0 {
		return min(c.Room, c.most)
	}
	return c.Room
}

// room is how many more runs may be taken in.
func (c *Controller) room() int {
	if c.drain || c.Check != nil && (c.checked == nil || c.checked.Refused() != nil) {
		return 0
	}
	n := c.places() - c.others - c.resting
	for _, i := range c.log.Items() {
		if i.State == "" || i.State == placement.Placed {
			n--
		}
	}
	return n
}

// compare holds the log against the installation, once in each term. A placement that only the installation knows is one that the log lost.
func (c *Controller) compare(ctx context.Context) error {
	term := c.log.Term()
	out, err := c.API.open(ctx, c.words())
	if err != nil {
		return c.refused(ctx, err)
	}
	known := map[string]string{}
	for _, i := range c.log.Items() {
		known[i.ID] = c.log.Number(i).String()
	}
	for _, p := range out.Placements {
		if known[p.Run] != p.Number {
			c.wentBack = true
			logx.Event(ctx, "controller.log_went_back", logx.ID(p.Run))
			return c.API.wentBack(ctx, c.words())
		}
	}
	if err := c.takeIn(out); err != nil {
		return err
	}
	c.compared, c.heard = term, c.Work.Clock.Now()
	return nil
}

// takeIn writes what the installation gave into the log. The count comes last, so that it never stands for a run that the log does not have.
func (c *Controller) takeIn(out taken) error {
	for _, r := range out.Runs {
		if _, err := c.log.Propose(placement.Entry{Kind: placement.Taken, Take: &placement.Run{ID: r.ID, Owner: r.Owner, Where: r.Members, Level: r.Level}}); err != nil {
			return err
		}
	}
	if out.Seen == "" || out.Seen == c.log.Seen() {
		return nil
	}
	_, err := c.log.Propose(placement.Entry{Kind: placement.Seen, Seen: out.Seen})
	return err
}

// refused looks at why the installation refused a leader, and does what follows from it.
func (c *Controller) refused(ctx context.Context, err error) error {
	var f Fault
	if !errors.As(err, &f) {
		return err
	}
	switch f.Code {
	case "log_went_back":
		c.wentBack = true
	case "not_leader", "no_vote":
		// A newer round may be the reason.
		c.called = time.Time{}
	case "restored":
		restore, _ := f.Details["restore"].(string)
		return c.restore(ctx, restore)
	}
	return err
}

// restore tells an installation whose database was put back what the log holds.
func (c *Controller) restore(ctx context.Context, name string) error {
	h := held{leader: c.words(), Restore: name, Since: c.log.Since(), Runs: []string{}, Placements: []placed{}, Ended: []string{}}
	if h.Since.IsZero() {
		h.Since = c.Work.Clock.Now()
	}
	now, items := c.Work.Clock.Now(), c.log.Items()
	for _, i := range items {
		switch {
		case i.State == "":
			h.Runs = append(h.Runs, i.ID)
		case i.State == placement.Placed:
			h.Placements = append(h.Placements, c.placedOf(i))
		case now.Sub(*i.EndedAt) < 24*time.Hour:
			h.Ended = append(h.Ended, i.ID)
		}
	}
	unknown, seen, err := c.API.restored(ctx, h)
	if err != nil {
		return err
	}
	for _, i := range items {
		if !slices.Contains(unknown, i.ID) {
			continue
		}
		switch i.State {
		case "":
			err = errors.Join(err, c.over(i, placement.Ended))
		case placement.Placed:
			err = errors.Join(err, c.stop(ctx, i.Owner, i.ID, "The installation does not know this run any more: its database was put back."))
		}
	}
	return errors.Join(err, c.takeIn(taken{Seen: seen}))
}

// over writes the end of a run into the log.
func (c *Controller) over(i placement.Item, kind placement.Kind) error {
	_, err := c.log.Propose(placement.Entry{Kind: kind, Run: i.ID, Position: i.Position})
	return err
}

// give writes into the log that this member has a run, if it may.
func (c *Controller) give(i *placement.Item) (given bool, err error) {
	if len(i.Where) > 0 && !slices.Contains(i.Where, c.Member) {
		return false, nil
	}
	a, err := c.log.Propose(placement.Entry{Kind: placement.Placed, Run: i.ID, Member: c.Member})
	if err != nil || !a.Took {
		return false, err
	}
	i.State, i.Member, i.Position = placement.Placed, c.Member, a.At
	return true, nil
}

// bring does what comes next for one run of the log.
func (c *Controller) bring(ctx context.Context, i placement.Item) error {
	switch i.State {
	case "":
		given, err := c.give(&i)
		if err != nil || !given {
			return err
		}
		return c.place(ctx, i)
	case placement.Placed:
		return c.place(ctx, i)
	}
	if i.Told {
		return nil
	}
	if i.Position != 0 {
		state := domain.PlacementEnded
		if i.State == placement.Lost {
			state = domain.PlacementLost
		}
		if err := c.API.placed(ctx, c.words(), c.placedOf(i), state, i.Contact); err != nil && code(err) != "not_placed" {
			return c.refused(ctx, err)
		}
	}
	_, err := c.log.Propose(placement.Entry{Kind: placement.Told, Run: i.ID})
	return err
}

// place tells the installation of a placement and gives the run to its member, which is this cluster. The owner of an item is the name of the
// owner's namespace: the installation made it from the caller, and the cluster learns nothing else of them.
func (c *Controller) place(ctx context.Context, i placement.Item) error {
	space, number := i.Owner, c.log.Number(i).String()
	var a Assignment
	err := c.Work.Kube.GetKind(ctx, Assignments, space, NameOf(i.ID), &a)
	switch {
	case err == nil && a.Spec.Number != number:
		// An older round placed it here. Its end comes under that number.
		return c.over(i, placement.Ended)
	case err == nil && a.Status.State == Reported:
		return c.over(i, placement.Ended)
	case err == nil:
		return nil
	case !errors.Is(err, kube.ErrNotFound):
		return err
	}
	if err := c.API.placed(ctx, c.words(), c.placedOf(i), domain.Placed, nil); err != nil {
		switch code(err) {
		case "not_taken", "already_placed", "run_over":
			return errors.Join(c.notMade(ctx, i.ID, number, ""), c.over(i, placement.Ended))
		}
		return c.refused(ctx, err)
	}
	return c.accept(ctx, space, i, number)
}

// accept fetches what a run needs and makes its assignment.
func (c *Controller) accept(ctx context.Context, space string, i placement.Item, number string) error {
	run := i.ID
	not := func(cause string) error {
		if err := c.notMade(ctx, run, number, cause); err != nil {
			return err
		}
		return c.over(i, placement.Ended)
	}
	if err := c.Work.Owners.Make(ctx, space); err != nil {
		return err
	}
	// The ten minutes count from before the call, so that they end here before they end there.
	before := c.Work.Clock.Now().UTC().Truncate(time.Second).Add(makeWithin)
	n, err := c.API.needs(ctx, run, number)
	switch code(err) {
	case "run_over":
		return not("")
	case "run_started":
		// Without its assignment nobody ends the run in time.
		if err := c.Work.remove(ctx, space, NameOf(run)); err != nil {
			return err
		}
		return not("The cluster lost what it knew of the run, and the end of the run with it.")
	}
	if err != nil {
		return err
	}
	spec := AssignmentSpec{Run: run, Number: number, Level: n.Level, Image: n.Image, Command: n.Command, TimeSeconds: n.Limits.TimeSeconds,
		Outputs: n.Outputs, Installation: n.Installation, Keys: n.Keys, MakeBefore: before}
	if w := n.Inputs.Workspace; w != nil {
		spec.Folder = &Folder{SHA256: w.SHA256}
		for _, p := range n.Workspace {
			spec.Folder.Pieces = append(spec.Folder.Pieces, p.Bytes)
		}
	}
	err = c.Work.Kube.CreateKind(ctx, Assignments, space, NewAssignment(space, spec), nil)
	switch {
	case errors.Is(err, kube.ErrExists):
		return nil
	case errors.Is(err, kube.ErrNotFound), errors.Is(err, kube.ErrRefused):
		// The namespace may be gone. The next turn makes it again.
		c.Work.Owners.Forget(space)
	}
	return err
}

// notMade tells the end of a run that has no assignment. Without a cause it is the one for which the run was to stop.
func (c *Controller) notMade(ctx context.Context, run, number, cause string) error {
	stop, err := c.API.state(ctx, run, number, domain.Preparing, nil)
	if code(err) == "not_placed" {
		return nil
	}
	if err != nil {
		return err
	}
	if cause == "" {
		cause = stop
	}
	if cause == "" {
		// It has its end already.
		cause = domain.StoppedCause
	}
	_, err = c.API.state(ctx, run, number, domain.Interrupted, &End{Cause: cause})
	return err
}

func (c *Controller) stop(ctx context.Context, space, run, cause string) error {
	err := c.Work.Kube.PatchKind(ctx, Assignments, space, NameOf(run), false, map[string]any{"spec": map[string]any{"stop": cause}}, nil)
	if errors.Is(err, kube.ErrNotFound) {
		return nil
	}
	return err
}

// work is the turn of a member: every assignment gets one step. Those of an older round go on as well.
func (c *Controller) work(ctx context.Context) error {
	if c.told == nil {
		c.told = map[string]telling{}
	}
	var failed error
	there, free, others, resting := map[string]bool{}, c.places(), 0, 0
	// Those of all owners. The namespace of each says whose it is.
	all, err := kube.ListKind[Assignment](ctx, c.Work.Kube, Assignments, "")
	if err != nil {
		return err
	}
	c.Work.Keep = c.keeps
	failed = errors.Join(c.hear(ctx, all), c.cutOff(ctx, all))
	for _, a := range all {
		there[a.Spec.Run] = true
		if a.Status.State == Reported {
			if c.Work.Files != nil {
				c.Work.Files.Forget(a.Spec.Run)
			}
			if at := a.Status.EndedAt; at != nil && c.Work.Clock.Now().Sub(*at) < restFor {
				resting++
			}
			failed = errors.Join(failed, c.sweep(ctx, a))
			continue
		}
		free--
		if c.log == nil || !strings.HasPrefix(a.Spec.Number, strconv.FormatUint(c.log.Round(), 10)+".") {
			others++
		}
		if c.Work.Clock.Now().Sub(c.reported) >= callEvery {
			// A step can take long while the installation does not answer.
			failed = errors.Join(failed, c.hear(ctx, all))
		}
		failed = errors.Join(failed, c.step(ctx, a.Meta.Namespace, a.Spec.Run))
	}
	for run := range c.told {
		if !there[run] {
			delete(c.told, run)
		}
	}
	c.API.free, c.others, c.resting = max(free-resting, 0), others, resting
	return failed
}

// step brings one run on and tells the installation what is new.
func (c *Controller) step(ctx context.Context, space, run string) error {
	a, err := c.Work.Step(ctx, space, run)
	if err != nil {
		return err
	}
	now := c.Work.Clock.Now()
	if last := c.told[run]; last.state == a.Status.State && last.made == (a.Status.Object != "") && now.Sub(last.at) < callEvery {
		return nil
	}
	number := a.Spec.Number
	if a.Status.State == Accepted && a.Status.Object != "" {
		if err := c.API.started(ctx, run, number); err != nil && code(err) != "not_placed" {
			return err
		}
	}
	state, end := domain.Starting, a.Status.End
	switch a.Status.State {
	case "":
		state = domain.Preparing
	case Started:
		state = domain.Running
	case Ended:
		state, end = end.State, &End{Cause: clean(end.Cause), ExitStatus: end.ExitStatus}
	}
	stop, err := c.API.state(ctx, run, number, state, end)
	if code(err) == "not_placed" {
		// Nobody asks for the end of this run any more. One that runs goes on: a database that was put back says in restore what it lacks.
		err = nil
	}
	if err != nil {
		return err
	}
	c.told[run] = telling{a.Status.State, a.Status.Object != "", now}
	if a.Status.State == Ended {
		next := a.Status
		next.State = Reported
		_, err = c.Work.say(ctx, a, next)
		return err
	}
	if stop != "" && a.Spec.Stop == "" {
		return c.stop(ctx, space, run, clean(stop))
	}
	return nil
}

// sweep removes an assignment that is over and its run, once the log does not need them any more. The run stays until then, so that a create
// that was held up finds the name taken: it is sent with a token of the owner, and no token holds that long.
func (c *Controller) sweep(ctx context.Context, a Assignment) error {
	if c.log == nil || a.Status.EndedAt == nil || c.Work.Clock.Now().Sub(*a.Status.EndedAt) < keepAssignment {
		return nil
	}
	for _, i := range c.log.Items() {
		if i.ID == a.Spec.Run && !i.Told {
			return nil
		}
	}
	if err := c.Work.remove(ctx, a.Meta.Namespace, a.Meta.Name); err != nil {
		return err
	}
	return c.Work.Kube.DeleteKind(ctx, Assignments, a.Meta.Namespace, a.Meta.Name, a.Meta.UID)
}

// clean makes a text from the cluster one that the installation takes as a cause.
func clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
	if r := []rune(s); len(r) > mostCause {
		s = string(r[:mostCause])
	}
	return s
}
