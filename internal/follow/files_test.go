package follow

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/result"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// waits creates a run that waits for this folder.
func (b *bench) waits(folder string, outputs ...string) string {
	b.t.Helper()
	return b.create(domain.Run{Command: []string{"exit", "0"}, Outputs: outputs, Inputs: b.declared(folder)})
}

func (b *bench) declared(folder string) domain.Inputs {
	sum := sha256.Sum256([]byte(folder))
	return domain.Inputs{Workspace: &domain.Upload{Bytes: int64(len(folder)), SHA256: hex.EncodeToString(sum[:])}}
}

func (b *bench) send(id string, position int, text string) {
	b.t.Helper()
	p := domain.InputPart{Position: int64(position), Bytes: int64(len(text)), Object: files.Input(files.Of(id), "workspace") + strconv.Itoa(position)}
	require.NoError(b.t, b.files.Put(b.t.Context(), p.Object, strings.NewReader(text), p.Bytes))
	there, err := b.store.AddPart(b.t.Context(), id, domain.Workspace, p)
	require.NoError(b.t, err)
	require.True(b.t, there)
}

func waiting(s domain.State) bool { return s == domain.Waiting }

func TestFollow_StartsWithTheLastPart_AndKeepsTheResult(t *testing.T) {
	b := open(t)
	b.server.Twice(true)
	stop := b.run(b.member("cpy_a"))
	id := b.waits("abcdef", "report", "logs/a")
	b.until(id, waiting)
	b.send(id, 0, "abc")
	require.Zero(t, b.place.starts[id])
	b.send(id, 3, "def")
	end, cause := b.ended(id)
	require.Equal(t, domain.Completed, end, cause)
	require.Equal(t, []domain.State{domain.Queued, domain.Preparing, domain.Waiting, domain.Starting, domain.Running, domain.Ending, domain.Completed}, b.states(id))
	parts, err := b.store.Result(t.Context(), id)
	require.NoError(t, err)
	want := []string{domain.PatchPart, "abcdef", "report", "report", "logs/a", "logs/a"}
	require.Len(t, parts, 3)
	for i, p := range parts {
		sum := sha512.Sum384([]byte(want[2*i+1]))
		require.Equal(t, domain.ResultPart{Number: i, Name: want[2*i], Bytes: int64(len(want[2*i+1])), SHA384: hex.EncodeToString(sum[:])}, p)
		r, err := b.files.Get(t.Context(), files.Result(files.Of(id), i))
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, want[2*i+1], string(got))
	}
	stop()
	require.Len(t, b.files.Keys(), 3, "the archive is gone")
	require.Zero(t, b.place.open)
}

func TestFollow_InputsThatDoNotCome(t *testing.T) {
	for name, set := range map[string]func(*Member){
		"no part for too long": func(f *Member) { f.Patience = 50 * time.Millisecond },
		"not whole in time":    func(f *Member) { f.InputsIn = 50 * time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			b := open(t)
			id := b.waits("abcdef")
			b.send(id, 0, "abc")
			f := b.member("cpy_a")
			set(f)
			b.run(f)
			end, cause := b.ended(id)
			require.Equal(t, domain.Failed, end)
			require.Equal(t, "The folder did not arrive in time: 3 of 6 bytes came.", cause)
			require.Zero(t, b.place.starts[id])
		})
	}
}

func TestFollow_AnotherDigest_FailsTheRun(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.waits("abcdef")
	b.send(id, 0, "abcdeX")
	end, cause := b.ended(id)
	require.Equal(t, domain.Failed, end)
	require.Equal(t, "The command could not be started: the bytes of the folder do not have the digest that was declared.", cause)
}

// A run that waits for its inputs holds up no other, and it can be stopped.
func TestFollow_WaitingTakesNoSlot(t *testing.T) {
	b := open(t)
	f := b.member("cpy_a")
	f.AtOnce = 1
	stop := b.run(f)
	one, two := b.waits("abc"), b.waits("abc")
	r := b.until(one, waiting)
	b.until(two, waiting)
	busy := b.queue(3600, "hold")
	b.until(busy, running)
	b.send(two, 0, "abc")
	next := b.queue(3600, "exit", "0")
	require.NoError(t, b.store.AskStop(t.Context(), r, "unused"))
	end, cause := b.ended(one)
	require.Equal(t, domain.Interrupted, end)
	require.Equal(t, domain.StoppedCause, cause)
	require.Zero(t, b.place.starts[two])
	close(b.place.free)
	for _, id := range []string{busy, two, next} {
		end, _ = b.ended(id)
		require.Equal(t, domain.Completed, end)
	}
	stop()
	require.Zero(t, f.busy)
	require.Zero(t, f.ready)
	require.Zero(t, f.waiting)
}

func TestFollow_ResultThatCannotBeKept_FailsTheRun(t *testing.T) {
	for why, cause := range map[error]string{
		errors.New("anything"): "The command ended with the status 0. Its result could not be kept.",
		result.ErrTooLarge:     "The command ended with the status 0. Its changes are larger than the limit and were not kept.",
	} {
		b := open(t)
		b.place.refuse = why
		b.run(b.member("cpy_a"))
		id := b.queue(60, "exit", "0")
		end, got := b.ended(id)
		require.Equal(t, domain.Failed, end)
		require.Equal(t, cause, got)
	}
}

// The end of a run does not depend on the object store: what it does not take is left out.
func TestFollow_ObjectStoreAway_LeavesAGap(t *testing.T) {
	b := open(t)
	b.files.Down(true)
	f := b.member("cpy_a")
	f.OutputIn = 10 * time.Millisecond
	b.run(f)
	id := b.queue(3600, "say", strconv.Itoa(first+block+7))
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end, "the empty patch needs no object")
	b.files.Down(false)
	require.Empty(t, b.files.Keys())
	events := b.events(id, 0)
	require.Len(t, b.states(id), 6)
	var gap int64
	for _, e := range events[4 : len(events)-2] {
		require.Equal(t, domain.EventGap, e.Type)
		gap += e.Bytes
	}
	require.EqualValues(t, first+block+7, gap)
}

// The object store keeps output, and its answers are lost. Whoever read that output finds the end
// behind it.
func TestFollow_AnswerOfTheObjectStoreLost(t *testing.T) {
	b := open(t)
	m := b.member("cpy_a")
	m.OutputIn = 10 * time.Millisecond
	b.files.Lose(1 << 30)
	b.run(m)
	id := b.queue(3600, "mix", "20", "hold")
	for len(b.events(id, 23)) == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	close(b.place.free)
	b.ended(id)
	after := b.events(id, 24)
	require.Len(t, after, 2)
	require.Equal(t, domain.Ending, after[0].State)
	require.EqualValues(t, 25, after[0].Position)
	require.Len(t, b.states(id), 6)
}

func TestFollow_ObjectStoreAwayForAWhile_NothingIsLost(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.waits("abcdef", "report")
	b.until(id, waiting)
	b.send(id, 0, "abcdef")
	b.files.Refuse(3)
	end, cause := b.ended(id)
	require.Equal(t, domain.Completed, end, cause)
	parts, err := b.store.Result(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, parts, 2)
}

func TestFollow_OutputsOverTheLimit_LeaveThePatch(t *testing.T) {
	b := open(t)
	b.run(b.member("cpy_a"))
	id := b.create(domain.Run{Command: []string{"exit", "0"}, Outputs: []string{"report", "huge"}})
	end, cause := b.ended(id)
	require.Equal(t, domain.Failed, end)
	require.Equal(t, "The command ended with the status 0. Its named outputs are larger than the limit together and were not all kept.", cause)
	parts, err := b.store.Result(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, parts, 2)
	require.Equal(t, domain.PatchPart, parts[0].Name)
}

// With all places for waiting runs taken, the other runs go on.
func TestFollow_ManyWaiting_HoldUpNoOther(t *testing.T) {
	b := open(t)
	f := b.member("cpy_a")
	f.waiting = mostWaiting
	one, plain := b.waits("abc"), b.queue(3600, "exit", "0")
	stop := b.run(f)
	end, _ := b.ended(plain)
	require.Equal(t, domain.Completed, end)
	stop()
	r, err := b.store.Run(t.Context(), "usr_a", one)
	require.NoError(t, err)
	require.Equal(t, domain.Queued, r.State)
}

func TestClean_AfterThirtyDays(t *testing.T) {
	b := open(t)
	clk := testkit.Clock(time.Now())
	b.store.Clock = clk
	f := b.member("cpy_a")
	stop := b.run(f)
	id := b.create(domain.Run{Command: []string{"say", strconv.Itoa(first + 9)}, Outputs: []string{"report"}})
	b.ended(id)
	stop()
	set := domain.Set{ID: ids.New("set"), Owner: "usr_a", Inputs: domain.Inputs{Workspace: &domain.Upload{Bytes: 1}}}
	_, err := b.store.CreateSet(t.Context(), set, "a", "")
	require.NoError(t, err)
	b.send(set.ID, 0, "a")
	// A run of the set ended with the others, and its files stay until the set has ended for so long.
	stop = b.run(f)
	of := b.create(domain.Run{Command: []string{"say", strconv.Itoa(first + 9)}, Outputs: []string{"report"}, Set: set.ID})
	b.ended(of)
	stop()
	keys := len(b.files.Keys())
	clk.Add(time.Hour)
	require.NoError(t, b.store.EndLine(t.Context(), set.ID, 0, domain.LineWaiting, domain.LineFailed, "An end."))
	require.NoError(t, b.store.EndSet(t.Context(), set.ID, domain.SetPlanning, domain.SetFailed, "An end."))
	clk.Add(domain.KeepFiles)
	require.NoError(t, f.cleanOnce(t.Context()))
	left := b.files.Keys()
	require.Len(t, left, keys-1, "the result of the run that belongs to no set is gone")
	for _, k := range left {
		require.True(t, strings.HasPrefix(k, "sets/"+set.ID+"/") || strings.HasPrefix(k, "runs/"+id+"/output/"), k)
	}
	clk.Add(time.Minute)
	b.files.Down(true)
	require.Error(t, f.cleanOnce(t.Context()))
	b.files.Down(false)
	require.NoError(t, f.cleanOnce(t.Context()))
	for _, k := range b.files.Keys() {
		require.Contains(t, k, "/output/")
	}
	old, err := b.store.WithOldFiles(t.Context(), 10)
	require.NoError(t, err)
	require.Empty(t, old)
	events := b.events(id, 0)
	var said int
	for _, e := range events {
		said += len(e.Data)
	}
	require.Equal(t, first, said, "the first output stays")
	require.Equal(t, domain.EventGap, events[len(events)-3].Type)
	require.EqualValues(t, 9, events[len(events)-3].Bytes)
	b.states(id)
	parts, err := b.store.Result(t.Context(), of)
	require.NoError(t, err)
	require.Empty(t, parts)
	events = b.events(of, 0)
	require.Equal(t, domain.EventGap, events[len(events)-3].Type)
}
