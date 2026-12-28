//go:build fakeplace

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/filestest"
	"github.com/iRavenIO/gleipnir/internal/follow"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/sets"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
)

// flows joins the parts of `follow` with the place fake and the stand-in adapter, and no stack.
type flows struct {
	t     *testing.T
	store *store.Store
	files *filestest.Store
}

func openFlows(t *testing.T) *flows {
	t.Helper()
	db, _ := rqtest.Open(t)
	return &flows{t: t, store: &store.Store{DB: db, Tenant: "tnt_a", Clock: clock.System{}}, files: &filestest.Store{}}
}

// follow starts what one copy of the service runs.
func (f *flows) follow() (stop func()) {
	f.t.Helper()
	t := f.t
	programs := t.TempDir()
	bin, err := filepath.Abs("../../test/proof/adapter/bin")
	require.NoError(t, err)
	require.NoError(t, os.Symlink(bin, filepath.Join(programs, "stand-in")))
	t.Setenv("GLEIPNIR_ADAPTERS", programs)
	at, offered, err := openPlace("fake")
	require.NoError(t, err)
	require.Equal(t, []string{"stand-in"}, offered)
	row := store.Place{Kind: "fake", Name: "fake", DefaultLevel: "normal", Adapters: offered}
	require.NoError(t, f.store.EnsurePlace(t.Context(), row))
	ctx, cancel := context.WithCancel(context.Background())
	var work sync.WaitGroup
	every := 10 * time.Millisecond
	work.Go(func() {
		(&sets.Keeper{Store: f.store, Files: f.files, Every: every, Patience: time.Hour, InputsIn: time.Hour}).Run(ctx)
	})
	work.Go(func() {
		(&follow.Follower{ID: ids.New("cpy"), Store: f.store, Place: at, Files: f.files, Row: row, AtOnce: 8, Every: every, Lost: time.Minute,
			Patience: time.Hour, InputsIn: time.Hour, OutputIn: time.Hour, ResultIn: time.Hour}).Run(ctx)
	})
	stop = func() { cancel(); work.Wait() }
	t.Cleanup(stop)
	return stop
}

func (f *flows) create(scenario, scenarios string, more ...string) string {
	f.t.Helper()
	t := f.t
	folder := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(folder, "scenarios.txt"), []byte(scenarios), 0o644))
	for _, name := range more {
		require.NoError(t, os.WriteFile(filepath.Join(folder, name), nil, 0o644))
	}
	var in bytes.Buffer
	require.NoError(t, archive.Pack(&in, folder))
	sum := sha256.Sum256(in.Bytes())
	at, err := f.store.Place(t.Context(), "")
	require.NoError(t, err)
	id := ids.New("set")
	size := int64(in.Len())
	_, err = f.store.CreateSet(t.Context(), domain.Set{ID: id, Owner: "usr_a", Kind: "flow", Adapter: "stand-in", Scenario: scenario, Level: "normal",
		Limits: domain.Limits{TimeSeconds: 3600}, Place: at.ID, Inputs: domain.Inputs{Workspace: &domain.Upload{Bytes: size, SHA256: hex.EncodeToString(sum[:])}}}, id, "")
	require.NoError(t, err)
	key := files.Input(files.Of(id), domain.Workspace) + "0"
	require.NoError(t, f.files.Put(t.Context(), key, &in, size))
	there, err := f.store.AddPart(t.Context(), id, domain.Workspace, domain.InputPart{Bytes: size, Object: key})
	require.NoError(t, err)
	require.True(t, there)
	return id
}

// until reads a set until it is as asked. Only the limit of the whole test bounds it.
func (f *flows) until(id string, is func(domain.Set, []domain.Line) bool) (domain.Set, []domain.Line) {
	f.t.Helper()
	for {
		s, err := f.store.Set(f.t.Context(), "usr_a", id)
		require.NoError(f.t, err)
		lines, err := f.store.Lines(f.t.Context(), id)
		require.NoError(f.t, err)
		running := 0
		for _, l := range lines[1:] {
			if l.State == domain.LineRunning && l.Number != domain.ReportLine {
				running++
			}
		}
		require.LessOrEqual(f.t, running, domain.LinesAtOnce)
		if is(*s, lines) {
			return *s, lines
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func setEnded(s domain.Set, _ []domain.Line) bool { return s.State.Ended() }

// left reads a part of the result of a line.
func (f *flows) left(set string, l domain.Line, number int) string {
	f.t.Helper()
	r, err := f.files.Get(f.t.Context(), files.Result(files.OfRun(domain.Run{ID: l.Run, Set: set}), number))
	require.NoError(f.t, err)
	var b bytes.Buffer
	_, err = b.ReadFrom(r)
	require.NoError(f.t, err)
	return b.String()
}

func TestFlow_OneScenarioAndAll(t *testing.T) {
	f := openFlows(t)
	f.follow()
	const five = "a 0 0\nb 0 0\nc 0 0\nd 0 0\ne 0 0\n"
	s, lines := f.until(f.create("c", five), setEnded)
	require.Equal(t, domain.SetCompleted, s.State, "%v", s.Cause)
	require.Len(t, lines, 3)
	patch := f.left(s.ID, lines[1], 0)
	require.Contains(t, patch, "+the result of c\n")
	require.Equal(t, 2, strings.Count(patch, "diff --git"), "a line gets the folder without what the plan left")

	s, lines = f.until(f.create("all", five), setEnded)
	require.Equal(t, domain.SetCompleted, s.State, "%v", s.Cause)
	require.Len(t, lines, 7)
	want := make([]string, 5)
	for i, name := range []string{"a", "b", "c", "d", "e"} {
		want[i] = fmt.Sprintf(`{"line":{"name":"%s","end":"completed","cause":"The command ended with the status 0.","exit_status":0},"result":{"scenario":"%s"}}`, name, name)
	}
	require.JSONEq(t, `{"lines":[`+strings.Join(want, ",")+`]}`, f.left(s.ID, lines[6], 1))

	s, lines = f.until(f.create("all", "a 0 0\nb 75 0\nc 3 0\nd 0 0\n"), setEnded)
	require.Equal(t, domain.SetFailed, s.State)
	require.Equal(t, "2 of 4 lines failed, the first is b.", *s.Cause)
	require.Equal(t, domain.WaitsCause, *lines[2].Cause)
	require.Equal(t, "The command ended with the status 3.", *lines[3].Cause)
	require.Equal(t, domain.LineCompleted, lines[4].State)
	report := f.left(s.ID, lines[5], 1)
	require.Contains(t, report, `{"name":"c","end":"failed","cause":"The command ended with the status 3.","exit_status":3}`)
	require.Contains(t, report, `{"scenario":"c"}`, "what a line that failed gave is there")

	s, _ = f.until(f.create("none of them", five), setEnded)
	require.Equal(t, "The plan was refused by the rule plan_empty: it has no line.", *s.Cause)
}

func TestFlow_FolderWithItsOwnLines_IsRefusedBeforeAnyLine(t *testing.T) {
	f := openFlows(t)
	f.follow()
	s, lines := f.until(f.create("all", "a 0 0\n", "lines"), setEnded)
	require.Equal(t, domain.SetFailed, s.State)
	require.Contains(t, *s.Cause, "name_taken")
	require.Contains(t, *s.Cause, "give it another name and send the folder in a new set")
	require.Len(t, lines, 1)

	// An ordinary run takes the same folder.
	parts, err := f.store.Parts(t.Context(), s.ID, domain.Workspace)
	require.NoError(t, err)
	r, err := f.store.Create(t.Context(), domain.Run{ID: ids.New("run"), Owner: s.Owner, Kind: "command", Level: "normal", Image: "standard",
		Command: []string{"test", "-f", "lines"}, Limits: s.Limits, Place: s.Place, Inputs: s.Inputs}, "a", "")
	require.NoError(t, err)
	there, err := f.store.AddPart(t.Context(), r.ID, domain.Workspace, parts[0])
	require.NoError(t, err)
	require.True(t, there)
	for !r.State.Ended() {
		now, err := f.store.Run(t.Context(), s.Owner, r.ID)
		require.NoError(t, err)
		r = *now
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, domain.Completed, r.State, "%v", r.Cause)
}

func TestFlow_ReportFails_LinesStay(t *testing.T) {
	f := openFlows(t)
	f.follow()
	s, lines := f.until(f.create("all", "a 0 0\n", "fail-report"), setEnded)
	require.Equal(t, domain.SetFailed, s.State)
	require.Equal(t, "The report failed. The command ended with the status 1.", *s.Cause)
	require.Equal(t, domain.LineCompleted, lines[1].State)
	require.Contains(t, f.left(s.ID, lines[1], 0), "+the result of a\n")
}

// follow is stopped right after the last line ended, wherever the set is then.
func TestFlow_FollowStoppedAsTheLastLineEnds_OneReport(t *testing.T) {
	f := openFlows(t)
	stop := f.follow()
	id := f.create("all", "a 0 0\n")
	f.until(id, func(s domain.Set, l []domain.Line) bool {
		if s.State == domain.SetReporting {
			return true
		}
		if len(l) < 2 || l[1].Run == "" {
			return false
		}
		r, err := f.store.Run(t.Context(), "usr_a", l[1].Run)
		require.NoError(t, err)
		return r.State.Ended()
	})
	stop()
	f.follow()
	f.until(id, setEnded)
	runs, err := f.store.Runs(t.Context(), "usr_a", 0, "", 100)
	require.NoError(t, err)
	require.Len(t, runs, 3, "the plan, the line and one report")
}

func TestFlow_FollowStoppedInTheMidst_EachLineRanOnce(t *testing.T) {
	f := openFlows(t)
	stop := f.follow()
	id := f.create("all", "a 0 0\nb 0 1000\nc 0 0\nd 0 0\n")
	// a has ended and b goes on for long.
	f.until(id, func(_ domain.Set, l []domain.Line) bool {
		if len(l) < 5 || !l[1].State.Ended() || l[2].Run == "" {
			return false
		}
		r, err := f.store.Run(t.Context(), "usr_a", l[2].Run)
		require.NoError(t, err)
		return r.State == domain.Running
	})
	stop()
	f.follow()
	s, lines := f.until(id, setEnded)
	require.NotEqual(t, domain.SetCompleted, s.State)
	require.Equal(t, domain.LineInterrupted, lines[2].State)
	runs, err := f.store.Runs(t.Context(), "usr_a", 0, "", 100)
	require.NoError(t, err)
	require.Len(t, runs, 6, "the plan, four lines and the report, each once")
}

func TestFlow_Stop_EndsItsRuns(t *testing.T) {
	f := openFlows(t)
	f.follow()
	id := f.create("all", "a 0 1000\nb 0 1000\nc 0 1000\n")
	f.until(id, func(_ domain.Set, l []domain.Line) bool { return len(l) == 4 && l[1].Run != "" && l[2].Run != "" })
	require.NoError(t, f.store.AskStopSet(t.Context(), id))
	s, lines := f.until(id, setEnded)
	require.Equal(t, domain.SetInterrupted, s.State)
	require.Empty(t, lines[3].Run)
	runs, err := f.store.Runs(t.Context(), "usr_a", 0, "", 100)
	require.NoError(t, err)
	for _, r := range runs {
		require.True(t, r.State.Ended())
	}
}
