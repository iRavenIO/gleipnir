package api

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/odin/pkg/ids"
)

func (c *clusters) runOf(who, run string) map[string]any {
	c.t.Helper()
	status, out := c.call(who, "GET", runs+"/"+run, "", "")
	require.Equal(c.t, 200, status)
	return out
}

// lose is the word of the leader that a run is lost, with the last contact.
func (m *controller) lose(run string, position int64, contact time.Time) string {
	m.c.t.Helper()
	return m.ask("POST", "placed", m.lead(map[string]any{"run": run, "member": m.id, "number": fmt.Sprintf("1.%d", position), "state": "lost",
		"last_contact": contact.UTC().Format(time.RFC3339Nano)}), nil)
}

func TestLost_TheResultComesAfterAll(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	m, _ := c.controller(true)
	who := map[string]any{"role": "admin", "sub": ids.New("usr")}
	me := c.issuer.Token(t, who)
	made := c.withNeeds(m, me, 2, `{"kind":"command","image":"standard","command":["true"],"outputs":["a.txt"],"limits":{"time_seconds":60}}`)
	lost, other := made[0], made[1]
	for i := range made {
		code, _ := m.tell(made[i], int64(i+1), "running", "")
		require.Empty(t, code)
	}
	require.NotContains(t, c.runOf(me, lost), "lost")
	contact := c.clock.Now()
	c.clock.Add(130 * time.Minute)
	me = c.issuer.Token(t, who)
	require.Equal(t, "invalid_request", m.lose(lost, 1, c.clock.Now().Add(time.Hour)), "no contact is in the future")
	require.Empty(t, m.lose(lost, 1, contact))
	require.Empty(t, m.lose(lost, 1, contact))

	state, cause := c.state(lost)
	require.Equal(t, []string{"lost", domain.LostCause}, []string{state, cause})
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "lost"}, c.states(lost))
	surely := contact.Add(90*time.Second + 80*time.Minute + time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")
	require.Equal(t, map[string]any{"surely_ended_at": surely, "end": nil}, c.runOf(me, lost)["lost"])
	_, out := c.call(c.admin(), "GET", membersPath+"/"+m.id+"/runs", "", "")
	for _, r := range out["runs"].([]any) {
		if r := r.(map[string]any); r["run"] == lost {
			require.Equal(t, []any{"lost", surely}, []any{r["state"], r["surely_ended_at"]})
		}
	}
	a, _ := m.open()
	require.Empty(t, a.Runs, "nobody is to place it again")
	require.Len(t, a.Placements, 1)

	// Its cluster comes back.
	code, stop := m.tell(lost, 1, "running", "")
	require.Empty(t, code)
	require.Equal(t, domain.LostCause, stop)
	require.Empty(t, m.piece(lost, 1, "1", 0, "late", ""))
	require.Empty(t, m.whole(lost, 1, "1", "late"))
	require.Equal(t, "not_placed", m.needs(lost, 1))
	code, _ = m.tell(lost, 9, "completed", "The command ended with the status 0.", 0)
	require.Equal(t, "not_placed", code, "another number")
	ended := c.clock.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	code, stop = m.tell(lost, 1, "completed", "The command ended with the status 0.", 0)
	require.Empty(t, code)
	require.Empty(t, stop)
	c.clock.Add(time.Minute)
	code, _ = m.tell(lost, 1, "failed", "Another word.", 1)
	require.Empty(t, code)
	now := c.runOf(me, lost)
	require.Equal(t, "lost", now["state"])
	require.Equal(t, map[string]any{"surely_ended_at": surely, "end": map[string]any{"state": "completed", "cause": "The command ended with the status 0.",
		"exit_status": 0.0, "at": ended}}, now["lost"])
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "lost"}, c.states(lost))
	require.Equal(t, "not_placed", m.piece(lost, 1, "0", 0, "too late", ""))
	_, out = c.call(me, "GET", runs+"/"+lost+"/result", "", "")
	require.Equal(t, "lost", out["end"])
	require.Len(t, out["outputs"], 1)

	// One that ended before the word of the leader stays as it was.
	code, _ = m.tell(other, 2, "completed", "The command ended with the status 0.", 0)
	require.Empty(t, code)
	require.Empty(t, m.lose(other, 2, contact))
	state, _ = c.state(other)
	require.Equal(t, "completed", state)
	require.NotContains(t, c.runOf(me, other), "lost")
}

// nobody is an installation that nobody reaches.
type nobody struct{}

func (nobody) RoundTrip(*http.Request) (*http.Response, error) { return nil, http.ErrServerClosed }

// The only voter starts again while the installation is away, and three hours pass. It leads itself: what runs goes on, and what its log holds
// gets its place.
func TestController_AStartWhileTheInstallationIsAway(t *testing.T) {
	c := openCluster(t)
	me := c.person()
	c.confirm()
	id := c.ask(me, 1, long)[0]
	c.until("it is made", func() bool { return c.base(id) != nil })
	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
	c.now.Close()
	c.start()
	c.now.API.HTTP = &http.Client{Transport: nobody{}}
	leads := func() bool { return c.shows("leads") == true }
	c.until("it leads again", leads)
	c.now.Close()

	// The leader had taken a run in before the installation went away.
	log, err := placement.Open(c.stores, c.entry.ID, 1)
	require.NoError(t, err)
	go func() {
		for range log.Committed() {
		}
	}()
	require.Eventually(t, log.IsLeader, time.Minute, time.Millisecond)
	waits := ids.New("run")
	_, err = log.Propose(placement.Entry{Kind: placement.Taken, Take: &placement.Run{ID: waits, Owner: c.space(id), Level: "normal"}})
	require.NoError(t, err)
	log.Close()
	c.start()
	c.now.API.HTTP = &http.Client{Transport: nobody{}}
	c.until("it leads again", leads)
	for range 180 {
		c.clock.Add(time.Minute)
		c.turn()
	}
	require.NotNil(t, c.base(id))
	require.Nil(t, c.base(id)["metadata"].(fields)["deletionTimestamp"])
	require.NotContains(t, c.assignment(id)["spec"], "stop")
	c.now.Close()
	log, err = placement.Open(c.stores, c.entry.ID, 1)
	require.NoError(t, err)
	t.Cleanup(log.Close)
	go func() {
		for range log.Committed() {
		}
	}()
	require.Eventually(t, log.IsLeader, time.Minute, time.Millisecond)
	for _, i := range log.Items() {
		require.Equal(t, placement.Placed, i.State, i.ID)
	}
	require.Len(t, log.Items(), 2)
}
