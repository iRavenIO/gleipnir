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
	"github.com/iRavenIO/gleipnir/internal/store"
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
	stop := b.run(b.follower("cpy_a"))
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
	for name, set := range map[string]func(*Follower){
		"no part for too long": func(f *Follower) { f.Patience = 50 * time.Millisecond },
		"not whole in time":    func(f *Follower) { f.InputsIn = 50 * time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			b := open(t)
			id := b.waits("abcdef")
			b.send(id, 0, "abc")
			f := b.follower("cpy_a")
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
	b.run(b.follower("cpy_a"))
	id := b.waits("abcdef")
	b.send(id, 0, "abcdeX")
	end, cause := b.ended(id)
	require.Equal(t, domain.Failed, end)
	require.Equal(t, "The command could not be started: the bytes of the folder do not have the digest that was declared.", cause)
}

// A run that waits for its inputs holds up no other, and it can be stopped.
func TestFollow_WaitingTakesNoSlot(t *testing.T) {
	b := open(t)
	f := b.follower("cpy_a")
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
		b.run(b.follower("cpy_a"))
		id := b.queue(60, "exit", "0")
		end, got := b.ended(id)
		require.Equal(t, domain.Failed, end)
		require.Equal(t, cause, got)
	}
}

// The end of a run does not depend on the object store: what it does not take becomes a gap.
func TestFollow_ObjectStoreAway_LeavesAGap(t *testing.T) {
	b := open(t)
	b.files.Down(true)
	f := b.follower("cpy_a")
	f.OutputIn = 10 * time.Millisecond
	b.run(f)
	id := b.queue(3600, "say", strconv.Itoa(inStore+block+7))
	end, _ := b.ended(id)
	require.Equal(t, domain.Completed, end, "the empty patch needs no object")
	events, err := b.store.Events(t.Context(), id, 0, 200)
	require.NoError(t, err)
	var said, gap int64
	for _, e := range events {
		require.False(t, e.InStore)
		said += int64(len(e.Data))
		if e.Type == domain.EventGap {
			gap += e.Bytes
		}
	}
	require.EqualValues(t, inStore, said)
	require.EqualValues(t, block+7, gap)
}

func TestFollow_ObjectStoreAwayForAWhile_NothingIsLost(t *testing.T) {
	b := open(t)
	b.run(b.follower("cpy_a"))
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
	b.run(b.follower("cpy_a"))
	id := b.create(domain.Run{Command: []string{"exit", "0"}, Outputs: []string{"report", "huge"}})
	end, cause := b.ended(id)
	require.Equal(t, domain.Failed, end)
	require.Equal(t, "The command ended with the status 0. Its named outputs are larger than the limit together and were not all kept.", cause)
	parts, err := b.store.Result(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, parts, 2)
	require.Equal(t, domain.PatchPart, parts[0].Name)
}

// With all places for waiting runs taken, the other runs go on and those of a lost follower get their end.
func TestFollow_ManyWaiting_HoldUpNoOther(t *testing.T) {
	b := open(t)
	f := b.follower("cpy_a")
	f.waiting = mostWaiting
	one, lost, plain := b.waits("abc"), b.queue(3600, "sleep"), b.queue(3600, "exit", "0")
	require.NoError(t, b.store.Move(t.Context(), store.Move{Run: lost, From: domain.Queued, To: domain.Preparing, Next: "cpy_gone", Position: 2}))
	stop := b.run(f)
	end, _ := b.ended(plain)
	require.Equal(t, domain.Completed, end)
	end, _ = b.ended(lost)
	require.Equal(t, domain.Interrupted, end)
	stop()
	r, err := b.store.Run(t.Context(), "usr_a", one)
	require.NoError(t, err)
	require.Equal(t, domain.Queued, r.State)
}

func TestClean_AfterThirtyDays(t *testing.T) {
	b := open(t)
	clk := testkit.Clock(time.Now())
	b.store.Clock = clk
	f := b.follower("cpy_a")
	stop := b.run(f)
	id := b.create(domain.Run{Command: []string{"say", strconv.Itoa(inStore + 9)}, Outputs: []string{"report"}})
	b.ended(id)
	stop()
	set := domain.Set{ID: ids.New("set"), Owner: "usr_a", Inputs: domain.Inputs{Workspace: &domain.Upload{Bytes: 1}}}
	_, err := b.store.CreateSet(t.Context(), set, "a", "")
	require.NoError(t, err)
	b.send(set.ID, 0, "a")
	// A run of the set ended with the others, and its files stay until the set has ended for so long.
	stop = b.run(f)
	of := b.create(domain.Run{Command: []string{"say", strconv.Itoa(inStore + 9)}, Outputs: []string{"report"}, Set: set.ID})
	b.ended(of)
	stop()
	keys := len(b.files.Keys())
	clk.Add(time.Hour)
	require.NoError(t, b.store.EndLine(t.Context(), set.ID, 0, domain.LineWaiting, domain.LineFailed, "An end."))
	require.NoError(t, b.store.EndSet(t.Context(), set.ID, domain.SetPlanning, domain.SetFailed, "An end."))
	clk.Add(domain.KeepFiles)
	require.NoError(t, f.cleanOnce(t.Context()))
	left := b.files.Keys()
	require.Len(t, left, keys-2, "those of the run that belongs to no set are gone")
	for _, k := range left {
		require.True(t, strings.HasPrefix(k, "sets/"+set.ID+"/"), k)
	}
	clk.Add(time.Minute)
	b.files.Down(true)
	require.Error(t, f.cleanOnce(t.Context()))
	b.files.Down(false)
	require.NoError(t, f.cleanOnce(t.Context()))
	require.Empty(t, b.files.Keys())
	old, err := b.store.WithOldFiles(t.Context(), 10)
	require.NoError(t, err)
	require.Empty(t, old)
	events, err := b.store.Events(t.Context(), id, 0, 200)
	require.NoError(t, err)
	require.Equal(t, domain.EventGap, events[len(events)-3].Type)
	require.EqualValues(t, 9, events[len(events)-3].Bytes)
	b.states(id)
	parts, err := b.store.Result(t.Context(), of)
	require.NoError(t, err)
	require.Empty(t, parts)
	events, err = b.store.Events(t.Context(), of, 0, 200)
	require.NoError(t, err)
	require.Equal(t, domain.EventGap, events[len(events)-3].Type)
}
