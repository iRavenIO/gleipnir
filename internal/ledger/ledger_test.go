package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/ledger"
	"github.com/iRavenIO/gleipnir/internal/ledger/ledgertest"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/send/sendtest"
	"github.com/iRavenIO/vor/tell"
)

type bench struct {
	*testing.T
	store    *store.Store
	server   *rqtest.Server
	book     *ledgertest.Book
	cache    *testkit.FakeCache
	recorder *ledger.Recorder
	place    string
}

func open(t *testing.T) *bench {
	t.Helper()
	db, server := rqtest.Open(t)
	clk := testkit.Clock(time.UnixMilli(1_800_000_000_000))
	s := &store.Store{DB: db, Tenant: "tnt_a", Clock: clk}
	require.NoError(t, s.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test"}))
	at, err := s.Place(t.Context(), "")
	require.NoError(t, err)
	b := &bench{T: t, store: s, server: server, book: &ledgertest.Book{}, cache: testkit.Cache(clk), place: at.ID}
	b.recorder = &ledger.Recorder{Store: s, Ledger: ledger.Ledger{Teller: b.book, Installation: "tnt_a"}, Cache: b.cache, Copy: "one"}
	return b
}

// run makes a run that the place has under a number.
func (b *bench) run() domain.Placement {
	b.Helper()
	r := domain.Run{ID: ids.New("run"), Owner: "usr_a", Kind: "command", GivenLevel: domain.GivenLevel{Level: "normal", Asked: "normal"},
		Image: "standard", Command: []string{"echo", "secret"}, Limits: domain.Limits{TimeSeconds: 5}, Place: b.place}
	_, err := b.store.Create(b.Context(), r, r.ID, "hash")
	require.NoError(b, err)
	return storetest.Place(b, b.store, "test", r.ID)
}

func (b *bench) count(c store.Counted) (int64, bool) {
	b.Helper()
	read, over, err := b.store.Count(b.Context(), c)
	require.NoError(b, err)
	return read, over
}

func (b *bench) end(on domain.Placement) {
	b.Helper()
	zero := int64(0)
	_, err := b.store.Report(b.Context(), store.Report{On: on, To: domain.Completed, Cause: "It used the image secret.", ExitStatus: &zero})
	require.NoError(b, err)
}

func (b *bench) actions() (out []string) {
	for _, a := range b.book.Acts() {
		out = append(out, a.Event.Action)
	}
	return out
}

// all is what the recorder tells of a run with the calls in two.
var all = []string{ledger.Call, ledger.CallRefused, ledger.RunStarted, ledger.RunEnded}

var two = []domain.Calls{{Minute: 7, Host: "example.com", Rule: "web", Count: 3, Failed: 1, Up: 10, Down: 20}, {Minute: 7, Refused: true, Rule: "default", Count: 2}}

func TestRecorder_CallsAndThenTheEnd(t *testing.T) {
	b := open(t)
	on := b.run()
	seal := fmt.Sprintf("%064d", 1)
	for range 2 {
		read, over := b.count(store.Counted{On: on, Read: 9, Calls: two})
		require.Equal(t, int64(9), read)
		require.False(t, over)
	}
	read, _ := b.count(store.Counted{On: on, After: 4, Read: 12, Calls: two})
	require.Equal(t, int64(9), read, "another process was first")
	b.count(store.Counted{On: on, After: 9, Read: 12, Seal: seal})
	b.count(store.Counted{On: on, After: 12, Read: 15, Calls: two})
	b.end(on)
	_, over := b.count(store.Counted{On: on, After: 12, Read: 15, Calls: two})
	require.True(t, over)

	require.NoError(t, b.recorder.Once(t.Context()))
	require.Equal(t, all, b.actions())
	acts := b.book.Acts()
	require.Equal(t, map[string]any{"member": b.place, "minute": 420000.0, "calls": 3.0, "failed": 1.0, "bytes_up": 10.0, "bytes_down": 20.0, "host": "example.com", "rule": "web"},
		ledgertest.Attrs(t, acts[0].Event))
	require.Equal(t, map[string]any{"member": b.place, "minute": 420000.0, "calls": 2.0, "rule": "default"}, ledgertest.Attrs(t, acts[1].Event))
	require.Equal(t, map[string]any{"run": on.Run, "part": 1.0, "origin": map[string]any{"kind": "person", "id": "usr_a"}, "for": "usr_a", "level": "normal"},
		ledgertest.Attrs(t, acts[2].Event))
	last := ledgertest.Attrs(t, acts[3].Event)
	for name, want := range map[string]any{"owner": "usr_a", "run": on.Run, "part": 1.0, "end": "completed", "exit_status": 0.0, "acts": map[string]any{"sent": 3.0, "refused": 2.0}, "log_seal_sha256": seal} {
		require.Equal(t, want, last[name], name)
	}
	require.NotContains(t, fmt.Sprint(last), "secret")
	require.Equal(t, on.Run, acts[3].Event.Targets[0].ID)

	require.NoError(t, b.recorder.Once(t.Context()))
	require.Len(t, b.book.Acts(), 4)
}

func TestRecorder_LosesNothing(t *testing.T) {
	b := open(t)
	on := b.run()
	var many []domain.Calls
	for i := range 250 {
		many = append(many, domain.Calls{Minute: 7, Host: fmt.Sprintf("h%d.example.com", i), Count: 1})
	}
	b.count(store.Counted{On: on, Read: 300, Calls: many})
	b.end(on)

	b.book.Refuse(errors.New("the disk is full"))
	require.Error(t, b.recorder.Once(t.Context()))
	b.book.Refuse(nil)

	// The copy dies between the record and the note, and another one goes on after its turn.
	ctx, die := context.WithCancel(t.Context())
	b.recorder.Ledger.Teller = dying{b.book, die}
	require.Error(t, b.recorder.Once(ctx))
	other := *b.recorder
	other.Copy, other.Ledger.Teller = "two", b.book
	require.NoError(t, other.Once(t.Context()))
	require.Len(t, b.book.Acts(), 100, "it is not its turn")
	b.store.Clock.(*testkit.FakeClock).Add(time.Minute)
	require.NoError(t, other.Once(t.Context()))

	var sent []string
	for _, a := range b.book.Acts() {
		sent = append(sent, a.Event.SourceID)
	}
	require.Len(t, sent, 352, "the first hundred came twice")
	require.Equal(t, "ended."+on.Run, sent[351])
	slices.Sort(sent)
	require.Len(t, slices.Compact(sent), 252, "and their ids say so")
}

type dying struct {
	*ledgertest.Book
	die func()
}

func (d dying) Keep(ctx context.Context, events ...send.Event) error {
	defer d.die()
	return d.Book.Keep(ctx, events...)
}

func TestLowered(t *testing.T) {
	book := &ledgertest.Book{}
	l := ledger.Ledger{Teller: book, Installation: "tnt_a"}
	r := domain.Run{ID: "run_a", Owner: "usr_a", Place: "mem_a", GivenLevel: domain.GivenLevel{Level: "normal", Asked: "isolated", LoweredBy: "usr_admin"}}
	made, err := l.Lowered(t.Context(), r, func() (domain.Run, error) { return domain.Run{ID: "run_before"}, nil })
	require.NoError(t, err)
	require.Equal(t, "run_before", made.ID)
	act := book.Acts()[0]
	require.Equal(t, map[string]any{"owner": "usr_a", "asked": "isolated", "level": "normal", "allowed_by": "usr_admin", "place": "mem_a"}, ledgertest.Attrs(t, act.Event))
	require.Equal(t, []string{"run_a", "run_before"}, []string{act.Event.Targets[0].ID, act.End.Targets[0].ID})

	refusal := errs.New("rate_limited")
	_, err = l.Lowered(t.Context(), r, func() (domain.Run, error) { return domain.Run{}, refusal })
	require.Equal(t, refusal, err)
	require.Equal(t, refusal, book.Acts()[1].Err)
	unknown := errors.New("the answer was lost")
	_, err = l.Lowered(t.Context(), r, func() (domain.Run, error) { return domain.Run{}, unknown })
	require.ErrorIs(t, err, unknown)
	require.NotEqual(t, unknown, book.Acts()[2].Err, "marked as one of which nobody knows")

	book.Refuse(errs.New(tell.NotRecorded))
	_, err = l.Lowered(t.Context(), r, func() (domain.Run, error) { t.Fatal("it was made"); return domain.Run{}, nil })
	require.True(t, errs.Is(err, tell.NotRecorded))

	r.LoweredBy = ""
	_, err = l.Lowered(t.Context(), r, func() (domain.Run, error) { return r, nil })
	require.NoError(t, err, "a run that got its level needs no record")
}

type installed []string

func (i installed) State(context.Context) (install.State, error) {
	return install.State{Version: "0.9.0", Products: i}, nil
}

type none struct{}

func (none) State(context.Context) (install.State, error) { return install.State{}, nil }

// The real sender, before a stand-in for Vör.
func TestVor(t *testing.T) {
	b := open(t)
	vor := sendtest.New(t)
	products := installed{"vor"}
	teller, err := tell.New(tell.Options{Service: "gleipnir", Dir: t.TempDir(), Address: vor.URL, Credential: send.Token(sendtest.Token), Install: products})
	require.NoError(t, err)
	t.Cleanup(func() { _ = teller.Close() })
	most := int64(1000)
	v := ledger.Vor{Teller: teller, Install: products, Most: func() int64 { return most }}
	b.recorder.Ledger.Teller = v
	on := b.run()
	b.count(store.Counted{On: on, Read: 9, Calls: two})
	b.end(on)
	require.Error(t, b.recorder.Once(t.Context()), "the folder is not open yet")
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		teller.Run(t.Context())
	}()
	t.Cleanup(func() { <-stopped }) // it writes into the folder until then
	require.Eventually(t, func() bool { return b.recorder.Once(t.Context()) == nil }, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return slices.Equal(vor.Actions(), all)
	}, 5*time.Second, 10*time.Millisecond)
	most = 0
	require.Error(t, v.Keep(t.Context(), send.Event{Action: "call"}))

	v.Install = none{}
	require.Error(t, v.Keep(t.Context(), send.Event{Action: "call"}), "a record that is missing says nothing of Vör")
	v.Install = installed{"huginn"}
	require.NoError(t, v.Keep(t.Context(), send.Event{Action: "call"}), "an installation without Vör")
}
