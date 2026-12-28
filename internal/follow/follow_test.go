package follow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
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
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
)

// stand is a place whose command is a word: `exit N`, `say N`, `mix N`, `hold`, `sleep` or `none`. The result of a run is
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
		if name == "large" {
			err = errors.Join(err, keep(name, domain.MostSetOutput+1, nil))
			continue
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
	require.NoError(t, b.store.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test", DefaultLevel: "normal"}))
	return b
}

func (b *bench) follower(id string) *Follower {
	return &Follower{ID: id, Store: b.store, Place: b.place, Files: b.files, Row: store.Place{Kind: "test", Name: "test", DefaultLevel: "normal"}, AtOnce: 4,
		Every: 5 * time.Millisecond, Lost: time.Minute, Patience: time.Minute, InputsIn: time.Hour, OutputIn: time.Hour, ResultIn: time.Hour}
}

// run lets followers work until the test or stop ends them.
func (b *bench) run(f *Follower) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.Run(ctx) }()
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

func (b *bench) states(id string) (out []domain.State) {
	b.t.Helper()
	events, err := b.store.Events(b.t.Context(), id, 0, 200)
	require.NoError(b.t, err)
	for i, e := range events {
		require.EqualValues(b.t, i+1, e.Position)
		if e.Type == domain.EventState {
			out = append(out, e.State)
		}
	}
	return out
}

func TestFollow_EndsAndCauses(t *testing.T) {
	b := open(t)
	b.run(b.follower("cpy_a"))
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
	b.run(b.follower("cpy_a"))
	b.run(b.follower("cpy_b"))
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
	stop := b.run(b.follower("cpy_a"))
	one, two := b.queue(60, "sleep"), b.queue(60, "sleep")
	r := b.until(one, running)
	b.until(two, running)
	for range 2 {
		require.NoError(t, b.store.AskStop(t.Context(), r, "unused"))
	}
	end, cause := b.ended(one)
	require.Equal(t, domain.Interrupted, end)
	require.Equal(t, domain.StoppedCause, cause)
	stop()
	end, cause = b.ended(two)
	require.Equal(t, domain.Interrupted, end)
	require.Equal(t, "The runner was shut down, and the run was ended with it.", cause)
	require.Equal(t, 2, b.place.killed)
}

// The follower of the runs is not there any more, and each run stood somewhere else when it went.
func TestFollow_RunsOfALostFollower_GetAnEnd(t *testing.T) {
	b := open(t)
	way := []domain.State{domain.Queued, domain.Preparing, domain.Starting, domain.Running, domain.Ending}
	var left []string
	for reached := 1; reached < len(way); reached++ {
		id := b.queue(60, "exit", "0")
		for i := 1; i <= reached; i++ {
			m := store.Move{Run: id, From: way[i-1], To: way[i], Follower: "cpy_gone", Next: "cpy_gone", Position: int64(i) + 1}
			if i == 1 {
				m.Follower = ""
			}
			require.NoError(t, b.store.Move(t.Context(), m))
		}
		left = append(left, id)
	}
	b.run(b.follower("cpy_a"))
	for _, id := range left {
		end, cause := b.ended(id)
		require.Equal(t, domain.Interrupted, end)
		require.Contains(t, cause, "was lost")
		states := b.states(id)
		require.Equal(t, domain.Interrupted, states[len(states)-1])
		require.Len(t, slices.DeleteFunc(states, func(s domain.State) bool { return !s.Ended() }), 1)
		require.Zero(t, b.place.starts[id])
	}
}

// What was read of a run may be older than its way.
func TestDrive_ARunOnItsWay_IsNotSentAgain(t *testing.T) {
	b := open(t)
	f := b.follower("cpy_a")
	f.mine = map[string]*trip{}
	id := b.queue(60, "exit", "0")
	r, err := b.store.Run(t.Context(), "usr_a", id)
	require.NoError(t, err)
	for range 3 {
		f.drive(t.Context(), *r, f.follow)
	}
	f.work.Wait()
	require.Equal(t, 1, b.place.starts[id])
	f.drive(t.Context(), *r, f.follow)
	f.drive(t.Context(), *r, f.close)
	f.work.Wait()
	require.Equal(t, 1, b.place.starts[id])
	require.Len(t, b.states(id), 6)
}

func TestFollow_OutputOverTheBound_LeavesAGap(t *testing.T) {
	b := open(t)
	b.run(b.follower("cpy_a"))
	id := b.queue(60, "say", strconv.Itoa(keep+5))
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	events, err := b.store.Events(t.Context(), id, 0, 200)
	require.NoError(t, err)
	var said, blocks, gap int64
	for _, e := range events {
		switch {
		case e.InStore:
			require.Empty(t, e.Data)
			r, err := b.files.Get(t.Context(), files.Output(files.Of(id), e.Position))
			require.NoError(t, err)
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Len(t, data, int(e.Bytes))
			blocks += e.Bytes
		case e.Type == domain.EventGap:
			gap += e.Bytes
		}
		said += int64(len(e.Data))
	}
	require.EqualValues(t, inStore, said)
	require.EqualValues(t, keep-inStore, blocks)
	require.EqualValues(t, 5, gap)
}

func TestFollow_StoreAwayForAWhile(t *testing.T) {
	b := open(t)
	b.run(b.follower("cpy_a"))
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

// Nothing asks the store again after the one sign, as when it hangs.
func TestSign_WithoutAnother_TheRunsEnd(t *testing.T) {
	b := open(t)
	f := b.follower("cpy_a")
	f.Lost = 300 * time.Millisecond
	ctx, cancel := context.WithCancelCause(t.Context())
	f.mine = map[string]*trip{"run_a": {cancel: cancel, leave: func() {}}}
	require.NoError(t, f.sign(t.Context()))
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
	require.True(t, waiting[pieces+1].InStore)
	require.Empty(t, o.gap())
	writes := 0
	for ; len(waiting) > 0; writes++ {
		waiting = waiting[len(oneWrite(waiting)):]
	}
	require.Equal(t, pieces/writeEvents+1, writes)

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
	o.write(place.Out, make([]byte, inStore))
	first := oneWrite(o.take(false))
	require.Len(t, first, writeBytes/piece)
}

func TestFollow_AlternatingStreams_KeepTheirOrder(t *testing.T) {
	b := open(t)
	b.run(b.follower("cpy_a"))
	id := b.queue(3600, "mix", "1200")
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end)
	last, err := b.store.LastPosition(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1206, last)
	events, err := b.store.Events(t.Context(), id, 4, 1200)
	require.NoError(t, err)
	for i, e := range events {
		require.Equal(t, []string{place.Out, place.Err}[i%2], e.Stream)
	}
}
