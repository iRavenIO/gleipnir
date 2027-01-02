package tell

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
)

type bench struct {
	*testing.T
	store  *store.Store
	server *rqtest.Server
	queue  *testkit.FakeQueue
	tell   *Publisher
}

func open(t *testing.T) *bench {
	t.Helper()
	db, server := rqtest.Open(t)
	clk := testkit.Clock(time.UnixMilli(1_800_000_000_000))
	s := &store.Store{DB: db, Tenant: "tnt_a", Clock: clk}
	require.NoError(t, s.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test"}))
	q := testkit.Queue("tnt_a", clk)
	return &bench{T: t, store: s, server: server, queue: q, tell: &Publisher{Store: s, Queue: q}}
}

func (b *bench) run(change func(*domain.Run)) domain.Run {
	b.Helper()
	at, err := b.store.Place(b.Context(), "")
	require.NoError(b, err)
	r := domain.Run{ID: ids.New("run"), Owner: "usr_a", Kind: "command", GivenLevel: domain.GivenLevel{Level: "normal", Asked: "isolated", LoweredBy: "usr_admin"},
		Image: "standard", Command: []string{"echo", "secret"}, Limits: domain.Limits{TimeSeconds: 5}, Outputs: []string{"report.json"}, Place: at.ID}
	if change != nil {
		change(&r)
	}
	made, err := b.store.Create(b.Context(), r, r.ID, "hash")
	require.NoError(b, err)
	return made
}

// said gives the types of the events of a run in their order, and the data of the last.
func (b *bench) said(run string) (types []string, last map[string]any) {
	b.Helper()
	for _, s := range b.queue.Sent("") {
		var data map[string]any
		require.NoError(b, json.Unmarshal(s.Message.Data, &data))
		if data["run"] == run {
			types, last = append(types, s.Subject+" "+s.Message.ID), data
		}
	}
	return types, last
}

func TestEvents_StartAndEnd(t *testing.T) {
	b := open(t)
	b.server.Twice(true)
	origin := ids.New("fir")
	r := b.run(func(r *domain.Run) {
		r.Origin = &domain.Origin{Product: "dagr", ID: origin, Schedule: "sch_a", ConfirmedBy: "usr_b"}
	})
	storetest.GoOn(t, b.store, "test", r.ID, domain.Preparing, domain.Starting)
	require.NoError(t, b.tell.Once(t.Context()))
	require.Empty(t, b.queue.Sent(""))

	storetest.GoOn(t, b.store, "test", r.ID, domain.Running)
	for range 2 {
		require.NoError(t, b.tell.Once(t.Context()))
	}
	types, data := b.said(r.ID)
	require.Equal(t, []string{Started + " " + r.ID + ".started"}, types)
	both := map[string]any{"run": r.ID, "owner": "usr_a", "origin": map[string]any{"product": "dagr", "id": origin},
		"level": "normal", "level_asked": "isolated", "level_lowered_by": "usr_admin", "place": r.Place, "started_at": "2027-01-15T08:00:00.000Z"}
	require.Equal(t, both, data)

	arrive := b.server.Late()
	on := storetest.On(t, b.store, "test", r.ID)
	require.NoError(t, b.store.Move(t.Context(), store.Move{Run: r.ID, From: domain.Running, To: domain.Ending, On: on, Position: 5}))
	arrive()
	three := int64(3)
	require.NoError(t, b.store.Move(t.Context(), store.Move{Run: r.ID, From: domain.Ending, To: domain.Failed, On: on, Position: 6, Cause: "It ended with 3.", ExitStatus: &three}))
	arrive = b.server.Late()
	require.NoError(t, b.tell.Once(t.Context()))
	arrive()
	require.NoError(t, b.tell.Once(t.Context()))
	types, data = b.said(r.ID)
	require.Equal(t, []string{Started + " " + r.ID + ".started", Ended + " " + r.ID}, types)
	both["state"], both["cause"], both["ended_at"], both["exit_status"] = "failed", "It ended with 3.", "2027-01-15T08:00:00.000Z", 3.0
	// These are all its fields: no command, no output, no name of a file.
	require.Equal(t, both, data)
	about := b.queue.Sent(Ended)[0].Message.About
	require.Equal(t, "gleipnir finished "+r.ID, about.Source+" "+about.Kind+" "+about.Subject)
	require.False(t, about.FromStranger())
}

func TestEvents_EndsWithoutAStart(t *testing.T) {
	b := open(t)
	waits := b.run(nil)
	require.NoError(t, b.store.AskStop(t.Context(), waits, domain.StoppedCause))
	lost := b.run(nil)
	storetest.GoOn(t, b.store, "test", lost.ID, domain.Preparing, domain.Interrupted)
	require.NoError(t, b.tell.Once(t.Context()))
	for _, r := range []domain.Run{waits, lost} {
		types, data := b.said(r.ID)
		require.Equal(t, []string{Ended + " " + r.ID}, types)
		require.Equal(t, "interrupted", data["state"])
		require.NotEmpty(t, data["cause"])
		require.Nil(t, data["started_at"])
		require.Nil(t, data["exit_status"])
	}
}

// slow breaks off after some messages.
type slow struct {
	*testkit.FakeQueue
	left int
}

func (s *slow) Send(ctx context.Context, m queue.Message) error {
	if s.left--; s.left < 0 {
		return errors.New("away")
	}
	return s.FakeQueue.Send(ctx, m)
}

// More runs than one look reads, with a queue that goes away again and again: each has its two events, the start first.
func TestEvents_TheQueueGoesAway(t *testing.T) {
	b := open(t)
	const runs = atOnce + 20
	var made []string
	for range runs {
		r := b.run(nil)
		storetest.GoOn(t, b.store, "test", r.ID, domain.Preparing, domain.Starting, domain.Running, domain.Ending, domain.Completed)
		made = append(made, r.ID)
	}
	q := &slow{FakeQueue: b.queue}
	b.tell.Queue = q
	for tries := 0; ; tries++ {
		require.Less(t, tries, 2*runs/50+2)
		q.left = 50
		if b.tell.Once(t.Context()) == nil {
			break
		}
	}
	require.Len(t, b.queue.Sent(""), 2*runs)
	for _, id := range made {
		types, _ := b.said(id)
		require.Equal(t, []string{Started + " " + id + ".started", Ended + " " + id}, types)
	}
	for _, due := range []func(context.Context, int) ([]store.Fact, error){b.store.StartsToTell, b.store.EndsToTell} {
		left, err := due(t.Context(), 1)
		require.NoError(t, err)
		require.Empty(t, left)
	}
}

// The store is asked often, so it reads only the runs that are due.
func TestEvents_AreFoundByTheirIndex(t *testing.T) {
	b := open(t)
	for index, which := range map[string]string{
		"gleipnir_runs_start_untold": `start_told_at IS NULL AND instr(marks, '"state":"running"') > 0 ORDER BY created_at, id`,
		"gleipnir_runs_end_untold":   "end_told_at IS NULL AND ended_at IS NOT NULL ORDER BY ended_at, id",
	} {
		rows, err := b.store.DB.Query(t.Context(), rq.Weak, rq.Stmt{SQL: "EXPLAIN QUERY PLAN SELECT owner FROM gleipnir_runs WHERE tenant_id = ? AND " + which, Args: []any{"tnt_a"}})
		require.NoError(t, err)
		var plan string
		for rows.Next() {
			var id, parent, none int64
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &none, &detail))
			plan += detail + "\n"
		}
		require.Contains(t, plan, index)
		require.NotContains(t, plan, "TEMP B-TREE")
	}
}
