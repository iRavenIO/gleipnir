package sets

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/filestest"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/storetest"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

const owner = "usr_a"

// bench has two copies of the keeper that look one after the other. The test itself is the member that has the runs.
type bench struct {
	t      *testing.T
	store  *store.Store
	files  *filestest.Store
	clock  *testkit.FakeClock
	copies [2]*Keeper
	place  string
}

func open(t *testing.T) *bench {
	t.Helper()
	db, server := rqtest.Open(t)
	server.Twice(true)
	b := &bench{t: t, files: &filestest.Store{}, clock: testkit.Clock(time.Now())}
	b.store = &store.Store{DB: db, Tenant: "tnt_a", Clock: b.clock}
	for i := range b.copies {
		b.copies[i] = &Keeper{Store: b.store, Files: b.files, Every: time.Millisecond, Patience: 5 * time.Minute, InputsIn: time.Hour}
	}
	require.NoError(t, b.store.EnsurePlace(t.Context(), store.Place{Kind: "test", Name: "test", DefaultLevel: "normal", Adapters: []string{"tool"}}))
	at, err := b.store.Place(t.Context(), "")
	require.NoError(t, err)
	require.Equal(t, []string{"tool"}, at.Adapters)
	b.place = at.ID
	return b
}

func (b *bench) look() {
	b.t.Helper()
	for _, k := range b.copies {
		require.NoError(b.t, k.look(b.t.Context()))
	}
}

func (b *bench) create() string {
	b.t.Helper()
	id := ids.New("set")
	_, err := b.store.CreateSet(b.t.Context(), domain.Set{ID: id, Owner: owner, Kind: "flow", Adapter: "tool", Scenario: "all", Level: "normal", Place: b.place,
		Limits: domain.Limits{TimeSeconds: 60}, Inputs: domain.Inputs{Workspace: &domain.Upload{Bytes: 6, SHA256: "x"}}}, id, "")
	require.NoError(b.t, err)
	return id
}

func (b *bench) send(id string, position int64, size int64) {
	b.t.Helper()
	there, err := b.store.AddPart(b.t.Context(), id, domain.Workspace, domain.InputPart{Position: position, Bytes: size, Object: fmt.Sprint(id, position)})
	require.NoError(b.t, err)
	require.True(b.t, there)
}

func (b *bench) set(id string) (domain.Set, []domain.Line) {
	b.t.Helper()
	s, err := b.store.Set(b.t.Context(), owner, id)
	require.NoError(b.t, err)
	lines, err := b.store.Lines(b.t.Context(), id)
	require.NoError(b.t, err)
	return *s, lines
}

func (b *bench) queued() []domain.Run {
	b.t.Helper()
	runs, err := b.store.InQueue(b.t.Context(), b.place, true, 200)
	require.NoError(b.t, err)
	return runs
}

// ends drives a queued run to its end, as a member does. plan, if there is one, is what it leaves.
func (b *bench) ends(r domain.Run, end domain.State, status int64, left string) {
	b.t.Helper()
	ctx := b.t.Context()
	on, from := storetest.Place(b.t, b.store, "test", r.ID), domain.Preparing
	for i, to := range []domain.State{domain.Starting, domain.Running, domain.Ending, end} {
		m := store.Move{Run: r.ID, From: from, To: to, On: on, Position: int64(i) + 3}
		if to == end {
			m.Cause, m.ExitStatus = "An end.", &status
			if left != "" {
				p := domain.ResultPart{Number: 1, Name: r.Outputs[0], Bytes: int64(len(left))}
				require.NoError(b.t, b.files.Put(ctx, files.Result(files.OfRun(r), 1), strings.NewReader(left), p.Bytes))
				require.NoError(b.t, b.store.KeepResult(ctx, on, []domain.ResultPart{{Name: "patch"}, p}))
			}
		}
		require.NoError(b.t, b.store.Move(ctx, m))
		from = to
	}
}

// reports ends the one run that a set whose lines have ended has in the queue: that of its report.
func (b *bench) reports(id string, end domain.State, left string) {
	b.t.Helper()
	s, _ := b.set(id)
	require.Equal(b.t, domain.SetReporting, s.State)
	runs := b.queued()
	require.Len(b.t, runs, 1)
	require.True(b.t, runs[0].IsReport())
	require.Equal(b.t, []string{"report"}, runs[0].Command)
	require.Equal(b.t, []string{"report.json"}, runs[0].Outputs)
	b.ends(runs[0], end, 0, left)
	b.look()
}

func planOf(names ...string) string {
	lines := make([]string, len(names))
	for i, n := range names {
		lines[i] = fmt.Sprintf(`{"name":"%s","command":["line","%s"]}`, n, n)
	}
	return `{"lines":[` + strings.Join(lines, ",") + `]}`
}

// planned makes a set whose plan has these lines.
func (b *bench) planned(names ...string) string {
	b.t.Helper()
	id := b.create()
	b.send(id, 0, 6)
	b.look()
	b.ends(b.queued()[0], domain.Completed, 0, planOf(names...))
	b.look()
	return id
}

func TestSet_TwoLinesAtOnce_EachOnce(t *testing.T) {
	b := open(t)
	id := b.create()
	b.look()
	require.Empty(t, b.queued(), "the folder is not whole")
	b.send(id, 0, 4)
	b.look()
	require.Empty(t, b.queued())
	b.send(id, 4, 2)
	b.look()
	runs := b.queued()
	require.Len(t, runs, 1)
	require.Equal(t, []string{"plan", "--scenario", "all"}, runs[0].Command)
	require.Equal(t, "tool", runs[0].Image)
	require.Equal(t, []string{"plan.json"}, runs[0].Outputs)
	parts, err := b.store.Parts(t.Context(), runs[0].ID, domain.Workspace)
	require.NoError(t, err)
	require.Len(t, parts, 2, "the run has the folder of the set")
	require.Equal(t, id+"0", parts[0].Object)
	b.ends(runs[0], domain.Completed, 0, planOf("a", "b", "c", "d", "e"))

	ran := map[string]int{}
	for range 5 {
		b.look()
		runs := b.queued()
		require.LessOrEqual(t, len(runs), 2)
		for _, r := range runs[:1] {
			require.Empty(t, r.Outputs)
			ran[r.Command[1]]++
			b.ends(r, domain.Completed, 0, "")
		}
	}
	b.look()
	b.reports(id, domain.Completed, "{}")
	require.Equal(t, map[string]int{"a": 1, "b": 1, "c": 1, "d": 1, "e": 1}, ran)
	s, lines := b.set(id)
	require.Equal(t, domain.SetCompleted, s.State)
	require.Equal(t, "Every line ended well.", *s.Cause)
	require.NotNil(t, s.EndedAt)
	require.Len(t, lines, 7)
	all, err := b.store.Runs(t.Context(), owner, 0, "", 100)
	require.NoError(t, err)
	require.Len(t, all, 7)
}

func TestSet_HowLinesEnd(t *testing.T) {
	b := open(t)
	id := b.planned("asks", "lost", "good")
	for _, r := range b.queued() {
		if r.Command[1] == "asks" {
			b.ends(r, domain.Failed, 75, "")
		} else {
			b.ends(r, domain.Interrupted, 0, "")
		}
	}
	b.look()
	runs := b.queued()
	require.Len(t, runs, 1, "a line that was interrupted is not run again")
	b.ends(runs[0], domain.Completed, 0, "")
	b.look()
	b.reports(id, domain.Completed, "{}")
	s, lines := b.set(id)
	require.Equal(t, domain.SetFailed, s.State)
	require.Equal(t, "1 of 3 lines failed, the first is asks.", *s.Cause)
	require.Equal(t, domain.WaitsCause, *lines[1].Cause)
	require.Equal(t, domain.LineInterrupted, lines[2].State)
	require.Equal(t, domain.LineCompleted, lines[3].State)

	id = b.planned("one")
	b.ends(b.queued()[0], domain.Interrupted, 0, "")
	b.look()
	b.reports(id, domain.Completed, "{}")
	s, _ = b.set(id)
	require.Equal(t, domain.SetInterrupted, s.State)
	require.Equal(t, "1 of 1 lines were interrupted, the first is one.", *s.Cause)
}

func TestSet_PlanThatIsNone(t *testing.T) {
	for cause, end := range map[string]func(*bench, domain.Run){
		"The plan failed. An end.": func(b *bench, r domain.Run) { b.ends(r, domain.Failed, 75, "") },
		"The plan was refused by the rule plan_missing: the adapter gave no plan.json.": func(b *bench, r domain.Run) { b.ends(r, domain.Completed, 0, "") },
		"The plan was refused by the rule line_twice: two lines have one name.":         func(b *bench, r domain.Run) { b.ends(r, domain.Completed, 0, planOf("a", "a")) },
	} {
		b := open(t)
		id := b.create()
		b.send(id, 0, 6)
		b.look()
		end(b, b.queued()[0])
		b.look()
		s, lines := b.set(id)
		require.Equal(t, domain.SetFailed, s.State)
		require.Equal(t, cause, *s.Cause)
		require.Len(t, lines, 1)
	}
}

func TestSet_LargePlan_IsWhole(t *testing.T) {
	b := open(t)
	names := make([]string, 1000)
	for i := range names {
		names[i] = fmt.Sprint("line-", i)
	}
	_, lines := b.set(b.planned(names...))
	require.Len(t, lines, 1001)
	require.Equal(t, "line-999", lines[1000].Name)
	require.Len(t, b.queued(), 2)
}

func TestSet_FolderThatDoesNotCome(t *testing.T) {
	b := open(t)
	id := b.create()
	b.clock.Add(4 * time.Minute)
	b.send(id, 0, 3)
	b.clock.Add(4 * time.Minute)
	b.look()
	s, _ := b.set(id)
	require.Equal(t, domain.SetPlanning, s.State)
	b.clock.Add(2 * time.Minute)
	b.look()
	s, _ = b.set(id)
	require.Equal(t, domain.SetFailed, s.State)
	require.Equal(t, "The plan failed. The folder did not arrive in time: 3 of 6 bytes came.", *s.Cause)
	require.Empty(t, b.queued())
	there, err := b.store.AddPart(t.Context(), id, domain.Workspace, domain.InputPart{Position: 3, Bytes: 3, Object: "late"})
	require.NoError(t, err)
	require.False(t, there)
}

func TestSet_Stop(t *testing.T) {
	b := open(t)
	before, planning, running := b.create(), b.create(), b.planned("a", "b", "c")
	b.send(planning, 0, 6)
	b.look()
	require.Len(t, b.queued(), 3)
	for _, id := range []string{before, planning, running} {
		require.NoError(t, b.store.AskStopSet(t.Context(), id))
	}
	b.look()
	b.look()
	require.Empty(t, b.queued())
	for _, id := range []string{before, planning, running} {
		s, lines := b.set(id)
		require.Equal(t, domain.SetInterrupted, s.State)
		require.Equal(t, domain.StoppedSetCause, *s.Cause)
		for _, l := range lines[1:] {
			require.Equal(t, domain.LineInterrupted, l.State)
		}
	}
	require.NoError(t, b.store.AskStopSet(t.Context(), running))
	s, _ := b.set(before)
	require.True(t, s.StopAsked)
}

// A copy was lost right after it let a line run: the run is made by another, once.
func TestSet_LineWithoutItsRun_GetsOne(t *testing.T) {
	b := open(t)
	id := b.create()
	b.send(id, 0, 6)
	require.NoError(t, b.store.Admit(t.Context(), id, 0))
	s, lines := b.set(id)
	one, err := b.store.LineRun(t.Context(), s, lines[0])
	require.NoError(t, err)
	// The other copy read the line before it had its run.
	two, err := b.store.LineRun(t.Context(), s, lines[0])
	require.NoError(t, err)
	require.Equal(t, one.ID, two.ID)
	b.look()
	require.Len(t, b.queued(), 1)
}

// The files are away for a while: the plan is read later, and nothing is taken for a broken plan.
func TestSet_ObjectStoreAway_PlanIsReadLater(t *testing.T) {
	b := open(t)
	id := b.create()
	b.send(id, 0, 6)
	b.look()
	b.ends(b.queued()[0], domain.Completed, 0, planOf("a"))
	b.files.Down(true)
	require.Error(t, b.copies[0].look(t.Context()))
	s, _ := b.set(id)
	require.Equal(t, domain.SetPlanning, s.State)
	b.files.Down(false)
	b.look()
	require.Len(t, b.queued(), 1)
}

func TestSet_HowTheReportEnds(t *testing.T) {
	for _, c := range []struct {
		line, report domain.State
		left         string
		want         domain.SetState
		cause        string
	}{
		{domain.Completed, domain.Failed, "", domain.SetFailed, "The report failed. An end."},
		{domain.Completed, domain.Completed, "", domain.SetFailed, "The report failed. The adapter gave no report.json."},
		{domain.Completed, domain.Interrupted, "", domain.SetInterrupted, "The report was interrupted. An end."},
		{domain.Failed, domain.Completed, "{}", domain.SetFailed, "1 of 1 lines failed, the first is a."},
		{domain.Failed, domain.Failed, "", domain.SetFailed, "The report failed. An end. 1 of 1 lines failed, the first is a."},
		{domain.Failed, domain.Interrupted, "", domain.SetFailed, "The report was interrupted. An end. 1 of 1 lines failed, the first is a."},
	} {
		b := open(t)
		id := b.planned("a")
		b.ends(b.queued()[0], c.line, 0, "")
		b.look()
		b.reports(id, c.report, c.left)
		s, _ := b.set(id)
		require.Equal(t, c.want, s.State, c.cause)
		require.Equal(t, c.cause, *s.Cause)
	}
}

func TestSet_StopWhileItReports(t *testing.T) {
	b := open(t)
	id := b.planned("a")
	b.ends(b.queued()[0], domain.Completed, 0, "")
	b.look()
	require.Len(t, b.queued(), 1)
	require.NoError(t, b.store.AskStopSet(t.Context(), id))
	b.look()
	b.look()
	s, _ := b.set(id)
	require.Equal(t, domain.SetInterrupted, s.State)
	require.Equal(t, domain.StoppedSetCause, *s.Cause)
	require.Empty(t, b.queued())
}

// The stop comes between the end of the last line and the report: there is none.
func TestSet_StopBeforeTheReport_HasNone(t *testing.T) {
	b := open(t)
	id := b.planned("a")
	b.ends(b.queued()[0], domain.Completed, 0, "")
	require.NoError(t, b.store.AskStopSet(t.Context(), id))
	require.NoError(t, b.store.BeginReport(t.Context(), id))
	b.look()
	s, lines := b.set(id)
	require.Equal(t, domain.SetInterrupted, s.State)
	require.Len(t, lines, 2)
}
