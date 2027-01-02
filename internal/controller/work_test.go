package controller

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/kubetest"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

type fields = map[string]any

const (
	space     = "gl-aaaaaaaaaaaaaaaaaaaa"
	runs      = "/apis/aviary.iraven.io/v1alpha1/namespaces/" + space + "/runs/"
	assigned  = "/apis/gleipnir.iraven.io/v1alpha1/namespaces/" + space + "/assignments/"
	policyAt  = "/apis/aviary.iraven.io/v1alpha1/clusterpolicies/aviary"
	finalizer = "aviary.iraven.io/remove-run"
)

type bench struct {
	*Work
	t      *testing.T
	server *kubetest.Server
	clock  *testkit.FakeClock
	run    string
}

func newBench(t *testing.T, change func(*AssignmentSpec)) *bench {
	t.Helper()
	clk := testkit.Clock(time.Date(2027, 1, 2, 8, 0, 0, 0, time.UTC))
	b := &bench{t: t, server: kubetest.New(t, clk), clock: clk, run: ids.New("run")}
	b.server.Set(policyAt, fields{"spec": fields{"levels": []any{fields{"name": "container"}}, "images": []any{fields{"name": "standard", "for": []any{"command"}}}}})
	b.Work = b.copyOf(b.server.Pod())
	require.NoError(t, b.Owners.Make(t.Context(), space))
	spec := AssignmentSpec{Run: b.run, Number: "2.17", Level: domain.LevelNormal, Image: domain.ImageStandard, Command: []string{"sh", "-c", "true"},
		TimeSeconds: 90, MakeBefore: clk.Now().Add(10 * time.Minute)}
	if change != nil {
		change(&spec)
	}
	require.NoError(t, b.Kube.CreateKind(t.Context(), Assignments, space, NewAssignment(space, spec), nil))
	return b
}

func (b *bench) copyOf(p *kubetest.Pod) *Work {
	return &Work{Kube: p.Client, Clock: b.clock, Owners: &owners.Owners{Kube: p.Client, Self: "controller", Clock: b.clock}}
}

func (b *bench) step() AssignmentState {
	b.t.Helper()
	a, err := b.Step(b.t.Context(), space, b.run)
	require.NoError(b.t, err)
	return a.Status
}

func (b *bench) base() map[string]any { return b.server.Read(runs + NameOf(b.run)) }

// says is what the operator of the base writes into the state.
func (b *bench) says(state fields) {
	b.t.Helper()
	o := b.base()
	require.NotNil(b.t, o)
	o["metadata"].(fields)["finalizers"] = []any{finalizer}
	o["status"] = state
	b.server.Set(runs+NameOf(b.run), o)
}

func (b *bench) running() {
	b.t.Helper()
	b.step()
	b.says(fields{"id": "run_A", "state": "running", "startedAt": b.clock.Now().Format(time.RFC3339)})
	require.Equal(b.t, Started, b.step().State)
}

func TestStep_FromAnAssignmentToItsEnd(t *testing.T) {
	b := newBench(t, nil)
	require.Equal(t, Accepted, b.step().State)
	made := b.base()
	require.Equal(t, fields{"createdBy": "system:serviceaccount:" + space + ":owner", "interaction": "none", "life": "task", "level": "container",
		"image": "standard", "program": fields{"kind": "command", "argv": []any{"sh", "-c", "true"}}, "settings": fields{"run.maxMinutes": 2.0}}, made["spec"])
	require.Equal(t, strings.ReplaceAll(b.run, "_", "-"), made["metadata"].(fields)["name"])
	for _, state := range []string{"preparing", "waiting", "starting"} {
		b.says(fields{"id": "run_A", "state": state})
		require.Equal(t, Accepted, b.step().State, state)
	}
	b.says(fields{"id": "run_A", "state": "running", "startedAt": b.clock.Now().Format(time.RFC3339)})
	require.Equal(t, Started, b.step().State)
	before := b.server.Read(assigned + NameOf(b.run))
	b.step()
	require.Equal(t, before, b.server.Read(assigned+NameOf(b.run)), "nothing new writes nothing")
	b.says(fields{"id": "run_A", "state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	zero := int64(0)
	end := &End{State: domain.Completed, Cause: "The command ended with the status 0.", ExitStatus: &zero}
	require.Equal(t, end, b.step().End)
	b.server.Set(runs+NameOf(b.run), nil)
	require.Equal(t, end, b.step().End, "an end stands")
	require.Nil(t, b.base())
}

func TestStep_Ends(t *testing.T) {
	for name, c := range map[string]struct {
		status fields
		state  domain.State
		cause  string
	}{
		"a status":    {fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 3}}, domain.Failed, "The command ended with the status 3."},
		"a signal":    {fields{"state": "completed", "end": fields{"reason": "exited", "signal": "SIGKILL"}}, domain.Failed, "The command was ended by a signal: SIGKILL."},
		"no status":   {fields{"state": "completed", "end": fields{"reason": "exited"}}, domain.Failed, "The command ended, and its status is not known."},
		"time":        {fields{"state": "interrupted", "end": fields{"reason": "time_limit"}}, domain.Interrupted, "The run reached its time limit of 90 seconds and was ended."},
		"keeper":      {fields{"state": "interrupted", "end": fields{"reason": "keeper_lost"}}, domain.Interrupted, "The cluster ended the run: keeper_lost."},
		"no reason":   {fields{"state": "failed"}, domain.Interrupted, "The cluster ended the run and gave no reason."},
		"not started": {fields{"state": "failed", "end": fields{"reason": "not_started"}, "failure": fields{"code": "start_failed", "message": "No node."}}, domain.Failed, "The cluster ended the run: start_failed: No node."},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, nil)
			b.step()
			b.says(c.status)
			end := b.step().End
			require.NotNil(t, end)
			require.Equal(t, c.state, end.State)
			require.Equal(t, c.cause, end.Cause)
		})
	}
}

func TestStep_RefusedByName(t *testing.T) {
	for cause, change := range map[string]func(*AssignmentSpec){
		"level_unavailable: this cluster does not offer the level isolated.": func(s *AssignmentSpec) { s.Level = domain.LevelIsolated },
		"image_not_offered: this cluster does not offer the image other.":    func(s *AssignmentSpec) { s.Image = "other" },
		"The cluster could not make the run in time.":                        func(s *AssignmentSpec) { s.MakeBefore = s.MakeBefore.Add(-10 * time.Minute) },
		domain.StoppedCause: func(s *AssignmentSpec) { s.Stop = domain.StoppedCause },
	} {
		b := newBench(t, change)
		require.Equal(t, cause, b.step().End.Cause)
		require.Nil(t, b.base(), "no run was made")
	}
}

// The policy may have images for agents alone, and names that a run cannot have.
func TestPolicy_ImagesForCommands(t *testing.T) {
	var p basePolicy
	require.NotNil(t, p.images(), "none is not the same as nothing said")
	require.NoError(t, json.Unmarshal([]byte(`{"spec":{"images":[{"name":"standard","for":["command","goose"]},{"name":"goose","for":["goose"]},{"name":"all"},`+
		`{"name":"`+strings.Repeat("a", 64)+`","for":["command"]},{"name":"skein","for":["command"]}]}}`), &p))
	require.Equal(t, []string{"standard", "skein"}, p.images())
}

func TestStep_Stop(t *testing.T) {
	b := newBench(t, nil)
	b.running()
	require.NoError(t, b.Kube.PatchKind(t.Context(), Assignments, space, NameOf(b.run), false, fields{"spec": fields{"stop": domain.StoppedCause}}, nil))
	require.Equal(t, domain.StoppedCause, b.step().Ending)
	require.Nil(t, b.base()["metadata"].(fields)["deletionTimestamp"], "the cause is kept first")
	b.step()
	require.NotNil(t, b.base()["metadata"].(fields)["deletionTimestamp"])
	require.Equal(t, Started, b.step().State, "it is not over while something of it is left")
	b.server.Set(runs+NameOf(b.run), nil)
	require.Equal(t, &End{State: domain.Interrupted, Cause: domain.StoppedCause}, b.step().End)
}

// A run that has not begun is stopped and not deleted, so the name stays taken.
func TestStep_StopBeforeTheBegin(t *testing.T) {
	b := newBench(t, nil)
	b.step()
	require.NoError(t, b.Kube.PatchKind(t.Context(), Assignments, space, NameOf(b.run), false, fields{"spec": fields{"stop": domain.StoppedCause}}, nil))
	b.step()
	require.Nil(t, b.base()["spec"].(fields)["stop"], "the cause is kept first")
	for range 2 {
		b.step()
		require.Equal(t, true, b.base()["spec"].(fields)["stop"])
		require.Nil(t, b.base()["metadata"].(fields)["deletionTimestamp"])
	}
	b.says(fields{"id": "run_A", "state": "interrupted", "end": fields{"reason": "stopped"}})
	require.Equal(t, &End{State: domain.Interrupted, Cause: domain.StoppedCause}, b.step().End)
}

func TestStep_TheLimitInSeconds(t *testing.T) {
	b := newBench(t, nil)
	b.running()
	b.clock.Add(89 * time.Second)
	require.Empty(t, b.step().Ending)
	b.clock.Add(time.Second)
	require.Equal(t, "The run reached its time limit of 90 seconds and was ended.", b.step().Ending)
}

// What test/proof showed: the base begins the program again when the database of the cluster lost the state of the run.
func TestStep_TheBaseBeganAgain(t *testing.T) {
	b := newBench(t, nil)
	b.running()
	b.says(fields{"id": "run_B", "state": "preparing"})
	require.Equal(t, domain.Interrupted, b.step().End.State)
	require.NotNil(t, b.base()["metadata"].(fields)["deletionTimestamp"], "the second program is ended")
}

func TestStep_TheObjectOfTheRun(t *testing.T) {
	b := newBench(t, nil)
	b.running()
	b.server.Set(runs+NameOf(b.run), nil)
	require.Equal(t, domain.Interrupted, b.step().End.State)
	require.Nil(t, b.base(), "it is not made a second time")

	b = newBench(t, nil)
	b.server.Set(runs+NameOf(b.run), fields{"metadata": fields{"name": NameOf(b.run), "annotations": fields{numberNote: "1.3"}}})
	require.Equal(t, "The cluster has an object of this run that another placement made.", b.step().End.Cause)
}

// The controller dies behind each of its writes, with and without the answer, and another copy goes on. There is one run of the base.
func TestStep_ACopyThatDies(t *testing.T) {
	for _, lost := range []bool{false, true} {
		for writes := range 4 {
			b := newBench(t, nil)
			first := b.copyOf(b.server.Pod().Dies(writes, lost))
			for range 3 {
				_, _ = first.Step(t.Context(), space, b.run)
			}
			require.Equal(t, Accepted, b.step().State)
			uid := b.base()["metadata"].(fields)["uid"]
			b.running()
			require.Equal(t, uid, b.base()["metadata"].(fields)["uid"])
		}
	}
}

// Two copies that work at once do not write over each other.
func TestStep_AnOldView(t *testing.T) {
	b := newBench(t, nil)
	b.running()
	var old Assignment
	require.NoError(t, b.Kube.GetKind(t.Context(), Assignments, space, NameOf(b.run), &old))
	b.says(fields{"id": "run_A", "state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	b.step()
	_, err := b.end(t.Context(), old, End{State: domain.Interrupted, Cause: "late"})
	require.ErrorIs(t, err, kube.ErrChanged)
	require.Equal(t, domain.Completed, b.step().End.State)
}
