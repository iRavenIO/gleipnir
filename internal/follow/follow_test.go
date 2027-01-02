package follow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/filestest"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// stand is a place whose command is a word: `exit N`, `say N`, `mix N` with or without `hold`, `hold`, `sleep` or `none`. The result of a run is
// the archive that went in as the patch, and each output with its name as the content.
type stand struct {
	mu     sync.Mutex
	starts map[string]int
	killed int
	// open counts the works that were not closed, and refuse is the answer of Collect.
	open   int
	refuse error
	free   chan struct{}
}

type standWork struct {
	s    *stand
	once sync.Once
	done chan struct{}
	exit place.Exit
	in   []byte
}

func (s *stand) Start(ctx context.Context, j place.Job) (place.Work, error) {
	s.mu.Lock()
	s.starts[j.Run]++
	s.open++
	s.mu.Unlock()
	w := &standWork{s: s, done: make(chan struct{})}
	if j.Workspace != nil {
		r, err := j.Workspace(ctx)
		if err != nil {
			return nil, err
		}
		if w.in, err = io.ReadAll(r); err != nil {
			return nil, err
		}
	}
	n := 0
	if len(j.Command) > 1 {
		n, _ = strconv.Atoi(j.Command[1])
	}
	switch j.Command[0] {
	case "none":
		return nil, errors.New("there is nothing")
	case "exit", "report":
		w.exit.Status = n
		w.once.Do(func() { close(w.done) })
	case "mix":
		for i := range n {
			j.Output([]string{place.Out, place.Err}[i%2], []byte("a"))
		}
		if len(j.Command) > 2 {
			go func() { <-s.free; w.once.Do(func() { close(w.done) }) }()
			break
		}
		w.once.Do(func() { close(w.done) })
	case "hold":
		go func() { <-s.free; w.once.Do(func() { close(w.done) }) }()
	case "say":
		j.Output(place.Out, []byte(strings.Repeat("a", n)))
		w.once.Do(func() { close(w.done) })
	}
	return w, nil
}

func (w *standWork) Kill() {
	w.once.Do(func() {
		w.s.mu.Lock()
		w.s.killed++
		w.s.mu.Unlock()
		w.exit.Signal = "killed"
		close(w.done)
	})
}

func (w *standWork) Wait() place.Exit { <-w.done; return w.exit }

func (w *standWork) Collect(_ context.Context, outputs []string, keep func(string, int64, io.ReadSeeker) error) error {
	if w.s.refuse != nil {
		return w.s.refuse
	}
	err := keep(domain.PatchPart, int64(len(w.in)), bytes.NewReader(w.in))
	for _, name := range outputs {
		if name == "huge" {
			return errors.Join(err, keep(name, domain.MostOutputs+1, nil))
		}
		err = errors.Join(err, keep(name, int64(len(name)), strings.NewReader(name)))
	}
	return err
}

func (w *standWork) Close() {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	w.s.open--
}

type bench struct {
	t      *testing.T
	store  *store.Store
	server *rqtest.Server
	place  *stand
	files  *filestest.Store
}

func open(t *testing.T) *bench {
	t.Helper()
	db, server := rqtest.Open(t)
	b := &bench{t: t, server: server, files: &filestest.Store{}, place: &stand{starts: map[string]int{}, free: make(chan struct{})}, store: &store.Store{DB: db, Tenant: "tnt_a", Clock: clock.System{}}}
	require.NoError(t, b.store.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test"}))
	return b
}

func (b *bench) member(id string) *Member {
	return &Member{Copy: id, Store: b.store, Place: b.place, Files: b.files, Row: store.Place{Kind: "test", Name: "test"}, AtOnce: 4,
		Every: 5 * time.Millisecond, Lost: time.Minute, Patience: time.Minute, InputsIn: time.Hour, OutputIn: time.Hour, ResultIn: time.Hour}
}

// run lets a copy work until the test or stop ends them.
func (b *bench) run(m *Member) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	stop = func() { cancel(); <-done }
	b.t.Cleanup(stop)
	return stop
}

func (b *bench) queue(seconds int64, command ...string) string {
	b.t.Helper()
	return b.create(domain.Run{Command: command, Limits: domain.Limits{TimeSeconds: seconds}})
}

func (b *bench) create(r domain.Run) string {
	b.t.Helper()
	at, err := b.store.Place(b.t.Context(), "")
	require.NoError(b.t, err)
	id := ids.New("run")
	r.ID, r.Owner, r.Kind, r.Level, r.Image, r.Place = id, "usr_a", "command", "normal", "standard", at.ID
	if r.Limits.TimeSeconds == 0 {
		r.Limits.TimeSeconds = 3600
	}
	_, err = b.store.Create(b.t.Context(), r, id, "")
	require.NoError(b.t, err)
	return id
}

// until waits for a state. Only the limit of the whole test bounds it.
func (b *bench) until(id string, is func(domain.State) bool) domain.Run {
	b.t.Helper()
	for {
		r, err := b.store.Run(b.t.Context(), "usr_a", id)
		require.NoError(b.t, err)
		if is(r.State) {
			return *r
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (b *bench) ended(id string) (domain.State, string) {
	b.t.Helper()
	r := b.until(id, domain.State.Ended)
	require.NotNil(b.t, r.Cause)
	require.NotNil(b.t, r.EndedAt)
	return r.State, *r.Cause
}

func running(s domain.State) bool { return s == domain.Running }

// events are those that the owner of a run gets.
func (b *bench) events(id string, after int64) []domain.Event {
	b.t.Helper()
	r, err := b.store.Run(b.t.Context(), "usr_a", id)
	require.NoError(b.t, err)
	l, err := b.store.Log(b.t.Context(), id)
	require.NoError(b.t, err)
	events, err := files.Events(b.t.Context(), b.files, *r, l, after, 200, 1<<30)
	require.NoError(b.t, err)
	return events
}

func (b *bench) states(id string) (out []domain.State) {
	b.t.Helper()
	for i, e := range b.events(id, 0) {
		require.EqualValues(b.t, i+1, e.Position)
		if e.Type == domain.EventState {
			out = append(out, e.State)
		}
	}
	return out
}

func TestFollow_EndsAndCauses(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	for _, c := range []struct {
		command []string
		seconds int64
		end     domain.State
		cause   string
	}{
		{[]string{"exit", "0"}, 60, domain.Completed, "The command ended with the status 0."},
		{[]string{"exit", "7"}, 60, domain.Failed, "The command ended with the status 7."},
		{[]string{"sleep"}, 1, domain.Interrupted, "The run reached its time limit of 1 seconds and was ended."},
	} {
		id := b.queue(c.seconds, c.command...)
		end, cause := b.ended(id)
		require.Equal(t, c.end, end)
		r := b.until(id, domain.State.Ended)
		if c.command[0] == "exit" {
			require.Equal(t, c.command[1], strconv.FormatInt(*r.ExitStatus, 10))
		} else {
			require.Nil(t, r.ExitStatus)
		}
		require.Equal(t, c.cause, cause)
		require.Equal(t, []domain.State{domain.Queued, domain.Preparing, domain.Starting, domain.Running, domain.Ending, c.end}, b.states(id))
	}
	id := b.queue(60, "none")
	end, cause := b.ended(id)
	require.Equal(t, domain.Failed, end)
	require.Equal(t, "The command could not be started: there is nothing.", cause)
	require.Equal(t, []domain.State{domain.Queued, domain.Preparing, domain.Starting, domain.Failed}, b.states(id))
}

func TestFollow_TwoCopies_StartEachRunOnce(t *testing.T) {
	b := open(t)
	b.server.Twice(true)
	var all []string
	for range 20 {
		all = append(all, b.queue(60, "exit", "0"))
	}
	b.run(b.member("cpy_a"))
	b.run(b.member("cpy_b"))
	for _, id := range all {
		end, _ := b.ended(id)
		require.Equal(t, domain.Completed, end)
		require.Len(t, b.states(id), 6)
	}
	for _, id := range all {
		require.Equal(t, 1, b.place.starts[id])
	}
}

func TestFollow_StopAndShutdown(t *testing.T) {
	b := open(t)
	stop := b.run(b.member("cpy_a"))
	one, two := b.queue(60, "sleep"), b.queue(60, "sleep")
	r := b.until(one, running)
	b.until(two, running)
	for range 2 {
		require.NoError(t, b.store.AskStop(t.Context(), r, "Because."))
	}
	end, cause := b.ended(one)
	require.Equal(t, domain.Interrupted, end)
	require.Equal(t, "Because.", cause)
	stop()
	end, cause = b.ended(two)
	require.Equal(t, domain.Interrupted, end)
	require.Equal(t, "The runner was shut down, and the run was ended with it.", cause)
	require.Equal(t, 2, b.place.killed)
}

// However a run ends, the runs that it started end with it. One of them is on its way and one waits in the queue.
func TestFollow_ChildrenEndWithTheirParent(t *testing.T) {
	b := open(t)
	b.server.Twice(true)
	m := b.member("cpy_a")
	m.AtOnce = 2
	b.run(m)
	parent := b.queue(2, "sleep")
	b.until(parent, running)
	child := func(key string) string {
		r, err := b.store.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: "usr_a", Parent: parent, Kind: domain.KindCommand,
			GivenLevel: domain.GivenLevel{Level: domain.LevelNormal}, Image: domain.ImageStandard, Command: []string{"sleep"},
			Limits: domain.Limits{TimeSeconds: 60}, Place: b.until(parent, running).Place}, key, "h")
		require.NoError(t, err)
		return r.ID
	}
	one := child("1")
	b.until(one, running)
	two := child("2")
	_, cause := b.ended(parent)
	require.Equal(t, "The run reached its time limit of 2 seconds and was ended.", cause)
	for _, id := range []string{one, two} {
		end, cause := b.ended(id)
		require.Equal(t, domain.Interrupted, end)
		require.Equal(t, domain.ParentCause, cause)
	}
}

// The copy that had the runs is not there any more, and each run stood somewhere else when it went. It might still live, so nobody
// starts one of them again or says how it ended.
func TestFollow_RunsOfALostCopy_AreCutOff(t *testing.T) {
	b := open(t)
	b.server.Twice(true)
	way := []domain.State{domain.Preparing, domain.Starting, domain.Running, domain.Ending}
	var left []string
	for reached := range way {
		id := b.queue(60, "exit", "0")
		storetest.GoOn(t, b.store, "test", id, way[:reached+1]...)
		left = append(left, id)
	}
	require.NoError(t, b.store.Silent(t.Context(), storetest.Copy))
	stop := b.run(b.member("cpy_a"))
	end, _ := b.ended(b.queue(60, "exit", "0"))
	require.Equal(t, domain.Completed, end)
	stop()
	for i, id := range left {
		require.Zero(t, b.place.starts[id])
		require.Len(t, b.states(id), i+2)
	}
	at, err := b.store.Place(t.Context(), "")
	require.NoError(t, err)
	found, err := b.store.PlacementsOf(t.Context(), at.ID, domain.PlaceNumber{}, 10)
	require.NoError(t, err)
	require.Len(t, found, len(left)+1)
	for _, p := range found[1:] {
		last := *p.CutOffAt
		require.Equal(t, domain.CutOff, p.Shown(last+domain.SilentAfter.Milliseconds(), last))
	}
	require.Nil(t, found[0].CutOffAt)
}

// Two members report for one run. Only the one that has it under its number is heard.
func TestFollow_AnotherNumber_IsRefused(t *testing.T) {
	b := open(t)
	id, other := b.queue(60, "sleep"), b.queue(60, "sleep")
	storetest.Place(t, b.store, "test", other)
	storetest.GoOn(t, b.store, "test", id, domain.Preparing, domain.Starting, domain.Running)
	right := storetest.On(t, b.store, "test", id)
	low := right
	low.Number.Position--
	low.Member = "mem_other"
	r, err := b.store.Run(t.Context(), "usr_a", id)
	require.NoError(t, err)
	say := func(on domain.Placement, text string) error {
		s := saying{t: &trip{m: b.member("cpy_a"), run: *r, on: on, position: 4}, waiting: []domain.Event{{Type: domain.EventOutput, Stream: "stdout", Data: []byte(text)}}}
		return s.next(t.Context())
	}
	require.ErrorIs(t, say(low, "wrong"), store.ErrNotPlaced)
	require.Empty(t, b.files.Keys())
	require.NoError(t, say(right, "right"))
	end := func(on domain.Placement, from, to domain.State, position int64) error {
		return b.store.Move(t.Context(), store.Move{Run: id, From: from, To: to, On: on, Position: position})
	}
	require.ErrorIs(t, end(low, domain.Running, domain.Ending, 6), store.ErrMoved)
	require.NoError(t, end(right, domain.Running, domain.Ending, 6))
	require.ErrorIs(t, b.store.KeepResult(t.Context(), low, []domain.ResultPart{{Name: "patch"}}), store.ErrMoved)
	parts, err := b.store.Result(t.Context(), id)
	require.NoError(t, err)
	require.Empty(t, parts)
	require.NoError(t, b.store.KeepResult(t.Context(), right, []domain.ResultPart{{Name: "patch"}}))
	require.ErrorIs(t, end(low, domain.Ending, domain.Failed, 7), store.ErrMoved)
	require.NoError(t, end(right, domain.Ending, domain.Completed, 7))
	// What the other wrote although it was refused is not read.
	require.NoError(t, files.PutPiece(t.Context(), b.files, files.Pieces(files.Of(id), low.Number), []domain.Event{{Position: 5, Type: "output", Data: []byte("wrong")}}))
	events := b.events(id, 4)
	require.Len(t, events, 3)
	require.Equal(t, "right", string(events[0].Data))
}

func TestFollow_OutputMakesNoWrites(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	m.Lost = 24 * time.Hour
	b.run(m)
	id := b.queue(3600, "mix", "100000", "hold")
	b.until(id, running)
	before := b.server.Writes.Load()
	for len(b.events(id, 100_003)) == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, before, b.server.Writes.Load())
	require.Less(t, len(b.files.Keys()), 100)
	close(b.place.free)
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	require.LessOrEqual(t, b.server.Writes.Load()-before, int64(3), "the change to ending, the result and the end")
	events := b.events(id, 100_002)
	require.Len(t, events, 4)
	require.EqualValues(t, 100_003, events[0].Position)
	require.EqualValues(t, 100_006, events[3].Position)
}

// A write that places a run arrives after its copy gave up on it. The copy ends the run and does not start it.
func TestFollow_PlacedTooLate_GetsAnEnd(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	m.log, m.mine = map[string]*trip{}, map[string]*trip{}
	require.NoError(t, m.speak(t.Context()))
	at, err := b.store.Place(t.Context(), "")
	require.NoError(t, err)
	var made []string
	for i, way := range [][]domain.State{{}, {domain.Starting, domain.Running}} {
		id := b.queue(60, "exit", "0")
		p := domain.Placement{Number: domain.PlaceNumber{Position: int64(i) + 7}, Run: id, Member: at.ID}
		require.NoError(t, b.store.PlaceInside(t.Context(), "cpy_a", p))
		from := domain.Preparing
		for j, to := range way {
			require.NoError(t, b.store.Move(t.Context(), store.Move{Run: id, From: from, To: to, On: p, Position: int64(j) + 3}))
			from = to
		}
		if len(way) > 0 {
			require.NoError(t, files.PutPiece(t.Context(), b.files, files.Pieces(files.Of(id), p.Number), []domain.Event{{Position: 5, Type: "output", Data: []byte("a")}}))
		}
		made = append(made, id)
	}
	require.NoError(t, m.look(t.Context()))
	m.work.Wait()
	for i, id := range made {
		end, _ := b.ended(id)
		require.Equal(t, domain.Interrupted, end)
		require.Zero(t, b.place.starts[id])
		require.Len(t, b.states(id), []int{3, 6}[i])
	}
	require.Empty(t, m.log)
}

// Another copy speaks for the member since this one called last. Its runs live on, also when it began to speak after this one read
// what is open.
func TestFollow_RunsOfTheCopyThatSpeaks_LiveOn(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	m.log, m.mine = map[string]*trip{}, map[string]*trip{}
	require.NoError(t, m.speak(t.Context()))
	require.NoError(t, b.store.Silent(t.Context(), "cpy_a"))
	id := b.queue(60, "sleep")
	storetest.GoOn(t, b.store, "test", id, domain.Preparing, domain.Starting, domain.Running)
	require.NoError(t, m.look(t.Context()))
	m.work.Wait()
	require.Len(t, b.states(id), 4)
	for who, n := range map[string]int{"cpy_a": 0, storetest.Copy: 1} {
		open, err := b.store.Inside(t.Context(), m.id, who)
		require.NoError(t, err)
		require.Len(t, open, n)
	}
	m.drive(t.Context(), domain.Run{ID: id, Owner: "usr_a"}, &trip{on: storetest.On(t, b.store, "test", id), found: true}, m.close)
	m.work.Wait()
	require.Len(t, b.states(id), 4)
}

// A read that breaks off is tried again. Only an object that is too short in the store becomes a gap.
func TestMoveOld_ShortReads(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	id := b.queue(60, "exit", "0")
	require.NoError(t, b.files.Put(t.Context(), files.Output(files.Of(id), 2), strings.NewReader("whole"), 5))
	require.NoError(t, b.files.Put(t.Context(), files.Output(files.Of(id), 3), strings.NewReader("sho"), 3))
	_, err := b.store.DB.Exec(t.Context(),
		rq.Stmt{SQL: "UPDATE gleipnir_runs SET state = 'completed', marks = ? WHERE id = ?", Args: []any{`[{"position":1,"at":1,"state":"running"},{"position":4,"at":1,"state":"completed"}]`, id}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_unmoved (run_id, position, happened_at, type, stream, bytes, in_store) VALUES (?, 2, 1, 'output', 'stdout', 5, 1), (?, 3, 1, 'output', 'stdout', 5, 1)", Args: []any{id, id}})
	require.NoError(t, err)
	b.files.Cut(1)
	_, err = m.moveOnce(t.Context())
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Len(t, b.files.Keys(), 2)
	more, err := m.moveOnce(t.Context())
	require.NoError(t, err)
	require.True(t, more)
	events := b.events(id, 1)
	require.Equal(t, "whole", string(events[0].Data))
	require.Equal(t, domain.Event{Position: 3, At: 1, Type: domain.EventGap, Bytes: 5}, events[1])
}

// timed refuses to move output without an end to it: files are removed an hour later.
type timed struct {
	files.Store
	t *testing.T
}

func (s timed) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	end, ok := ctx.Deadline()
	require.True(s.t, ok)
	require.Less(s.t, time.Until(end), time.Hour/2)
	return s.Store.Put(ctx, key, r, size)
}

// The files of a run are removed after 30 days, whatever moves its old output at that time.
func TestMoveOld_OfAnOldRun(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	id := b.queue(60, "exit", "0")
	of := files.Of(id)
	require.NoError(t, b.files.Put(t.Context(), files.Output(of, 2), strings.NewReader("block"), 5))
	_, err := b.store.DB.Exec(t.Context(),
		rq.Stmt{SQL: "UPDATE gleipnir_runs SET state = 'completed', ended_at = 1, marks = ? WHERE id = ?", Args: []any{`[{"position":1,"at":1,"state":"running"},{"position":3,"at":1,"state":"completed"}]`, id}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_unmoved (run_id, position, happened_at, type, stream, bytes, in_store) VALUES (?, 2, 1, 'output', 'stdout', 5, 1)", Args: []any{id}})
	require.NoError(t, err)
	old, err := b.store.WithOldFiles(t.Context(), 10)
	require.NoError(t, err)
	require.Empty(t, old, "it waits until its output is moved")
	_, late, err := b.store.Unmoved(t.Context(), 10)
	require.NoError(t, err)
	m.Files = timed{b.files, t}
	m.moveOld(t.Context())
	m.Files = b.files
	require.NoError(t, m.cleanOnce(t.Context()))
	require.Equal(t, "block", string(b.events(id, 1)[0].Data), "not yet")
	// Another copy read the same rows, writes the same later, and ends.
	late[0].Data, late[0].Bytes = []byte("block"), 0
	require.NoError(t, files.PutPiece(t.Context(), b.files, files.Pieces(of, domain.PlaceNumber{}), late))
	clk := testkit.Clock(time.Now())
	clk.Add(time.Hour + time.Second)
	b.store.Clock = clk
	require.NoError(t, m.cleanOnce(t.Context()))
	require.Len(t, b.files.Keys(), 1)
	require.Equal(t, domain.Event{Position: 2, At: 1, Type: domain.EventGap, Bytes: 5}, b.events(id, 1)[0])
}

// Output that an older release kept in rows and in objects of its own is read as before.
func TestMoveOld(t *testing.T) {
	b := open(t)
	id := b.queue(60, "exit", "0")
	require.NoError(t, b.files.Put(t.Context(), files.Output(files.Of(id), 6), strings.NewReader("block"), 5))
	_, err := b.store.DB.Exec(t.Context(),
		rq.Stmt{SQL: "UPDATE gleipnir_runs SET state = 'completed', marks = ? WHERE id = ?", Args: []any{`[{"position":1,"at":1,"state":"queued","cause":null},` +
			`{"position":4,"at":1,"state":"running","cause":null},{"position":9,"at":1,"state":"completed","cause":"So."}]`, id}},
		rq.Stmt{SQL: "INSERT INTO gleipnir_unmoved (run_id, position, happened_at, type, stream, data, bytes, in_store) VALUES (?, 5, 1, 'output', 'stdout', ?, NULL, NULL)," +
			" (?, 6, 1, 'output', 'stderr', NULL, 5, 1), (?, 7, 1, 'output', 'stderr', NULL, 6, 1), (?, 8, 1, 'gap', NULL, NULL, 3, NULL)", Args: []any{id, []byte("row"), id, id, id}})
	require.NoError(t, err)
	l, err := b.store.Log(t.Context(), id)
	require.NoError(t, err)
	require.True(t, l.Unmoved)
	b.member("cpy_a").moveOld(t.Context())
	l, err = b.store.Log(t.Context(), id)
	require.NoError(t, err)
	require.False(t, l.Unmoved)
	require.Equal(t, []domain.Event{
		{Position: 5, At: 1, Type: domain.EventOutput, Stream: "stdout", Data: []byte("row")},
		{Position: 6, At: 1, Type: domain.EventOutput, Stream: "stderr", Data: []byte("block"), Block: true},
		{Position: 7, At: 1, Type: domain.EventGap, Bytes: 6},
		{Position: 8, At: 1, Type: domain.EventGap, Bytes: 3},
	}, b.events(id, 4)[:4])
}

// What was read of a run may be older than its way.
func TestDrive_ARunOnItsWay_IsNotSentAgain(t *testing.T) {
	b := open(t)
	f := b.member("cpy_a")
	f.log, f.mine = map[string]*trip{}, map[string]*trip{}
	require.NoError(t, f.speak(t.Context()))
	id := b.queue(60, "exit", "0")
	r, err := b.store.Run(t.Context(), "usr_a", id)
	require.NoError(t, err)
	for range 3 {
		f.drive(t.Context(), *r, nil, f.follow)
	}
	f.work.Wait()
	require.Equal(t, 1, b.place.starts[id])
	f.drive(t.Context(), *r, nil, f.follow)
	f.drive(t.Context(), *r, nil, f.close)
	f.work.Wait()
	require.Equal(t, 1, b.place.starts[id])
	require.Len(t, b.states(id), 6)
}

func TestFollow_OutputOverTheBound_LeavesAGap(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.queue(60, "say", strconv.Itoa(keep+5))
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	var said, blocks, gap int64
	for _, e := range b.events(id, 0) {
		switch {
		case e.Block:
			blocks += int64(len(e.Data))
		case e.Type == domain.EventGap:
			gap += e.Bytes
		default:
			said += int64(len(e.Data))
		}
	}
	require.EqualValues(t, first, said)
	require.EqualValues(t, keep-first, blocks)
	require.EqualValues(t, 5, gap)
}

func TestFollow_StoreAwayForAWhile(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.queue(3600, "hold")
	b.until(id, running)
	b.server.Down(true)
	close(b.place.free)
	for b.server.Refused.Load() < 10 {
		time.Sleep(5 * time.Millisecond)
	}
	b.server.Down(false)
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	require.Len(t, b.states(id), 6)
}

// Nothing asks the database again after the one call, as when it hangs.
func TestSpeak_WithoutAnother_TheRunsEnd(t *testing.T) {
	b := open(t)
	f := b.member("cpy_a")
	f.Lost = 300 * time.Millisecond
	ctx, cancel := context.WithCancelCause(t.Context())
	f.mine = map[string]*trip{"run_a": {cancel: cancel, leave: func() {}}}
	require.NoError(t, f.speak(t.Context()))
	<-ctx.Done()
	require.ErrorIs(t, context.Cause(ctx), errGone)
}

func TestOutput_ManySmallPieces_AreKeptInBlocks(t *testing.T) {
	now := int64(1)
	o := &output{now: func() int64 { return now }}
	for i := range pieces + 1000 {
		o.write([]string{place.Out, place.Err}[i%2], []byte("ab"))
	}
	waiting := o.take(false)
	require.Len(t, waiting, pieces+2)
	require.Equal(t, strings.Repeat("ab", 500), string(waiting[pieces].Data))
	require.True(t, waiting[pieces+1].Block)
	require.Zero(t, o.left())
	writes := 0
	for ; len(waiting) > 0; writes++ {
		waiting = waiting[len(oneObject(waiting)):]
	}
	require.Equal(t, pieces/objectEvents+1, writes)

	// A block waits until it is full or old, or until the end.
	o.write(place.Out, []byte("a"))
	require.Empty(t, o.take(false))
	now += blockWait.Milliseconds()
	require.Len(t, o.take(false), 1)
	o.write(place.Out, []byte("a"))
	require.Len(t, o.take(true), 1)
	o.write(place.Out, make([]byte, block+1))
	require.Len(t, o.take(false), 2)

	o = &output{now: func() int64 { return 1 }}
	o.write(place.Out, make([]byte, first+block))
	require.Len(t, oneObject(o.take(false)), first/piece)
}

func TestFollow_AlternatingStreams_KeepTheirOrder(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.queue(3600, "mix", "1200")
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	require.Len(t, b.events(id, 1204), 2)
	for i, e := range b.events(id, 4) {
		require.Equal(t, []string{place.Out, place.Err}[i%2], e.Stream)
	}
}
