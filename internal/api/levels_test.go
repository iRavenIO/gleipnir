package api

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/ledger"
	"github.com/iRavenIO/gleipnir/internal/ledger/ledgertest"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/tell"
)

var (
	isolated = strings.Replace(hi, `"normal"`, `"isolated"`, 1)
	exact    = strings.Replace(isolated, `{"kind"`, `{"level_exact":true,"kind"`, 1)
	unnamed  = strings.Replace(hi, `"level":"normal",`, "", 1)
)

// A run gets less than it asked for only where an administrator allowed it, and then everybody can see it.
func TestLevel_ServedBelow(t *testing.T) {
	c := openClusters(t)
	one, _ := c.join()
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	for _, body := range []string{isolated, exact} {
		e := c.refused("level_unavailable", 409, c.me, "POST", runs, ids.New("idm"), body)
		require.Equal(t, map[string]any{"level": "isolated"}, e["details"])
	}

	one.ServeBelow = "normal"
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	_, out := c.call(c.me, "GET", membersPath, "", "")
	row := out["members"].([]any)[0].(map[string]any)
	by := row["serve_below_by"]
	require.Regexp(t, "^usr_", by)
	require.Equal(t, []any{"normal", servedBelow}, []any{row["serve_below"], row["note"]})
	require.Equal(t, []any{"normal"}, row["levels"])

	// Another administrator changes something else: who allowed it stays.
	first := c.me
	c.me = c.admin()
	one.Tags = []string{"a=b"}
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	c.me = first

	given := map[string]any{"level": "normal", "level_asked": "isolated", "level_lowered_by": by}
	status, made := c.call(c.me, "POST", runs, "lowered", isolated)
	require.Equal(t, 201, status, made)
	_, read := c.call(c.me, "GET", runs+"/"+made["id"].(string), "", "")
	_, log := c.call(c.me, "GET", runs+"/"+made["id"].(string)+"/events", "", "")
	event := log["events"].([]any)[0].(map[string]any)
	require.Equal(t, "queued", event["state"])
	for field, want := range given {
		require.Equal(t, want, made[field], field)
		require.Equal(t, want, read[field], field)
		require.Equal(t, want, event[field], field)
	}
	c.refused("level_unavailable", 409, c.me, "POST", runs, ids.New("idm"), exact)
	status, made = c.call(c.me, "POST", runs, ids.New("idm"), hi)
	require.Equal(t, 201, status, made)
	require.Equal(t, "normal", made["level_asked"])
	require.NotContains(t, made, "level_lowered_by")

	// A place that has the level gives it, and one that takes its word back lowers no later run.
	one.Levels, one.ServeBelow = domain.Levels(), ""
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	status, made = c.call(c.me, "POST", runs, ids.New("idm"), exact)
	require.Equal(t, 201, status, made)
	require.Equal(t, "isolated", made["level"])
	_, out = c.call(c.me, "GET", membersPath, "", "")
	row = out["members"].([]any)[0].(map[string]any)
	require.Nil(t, row["serve_below_by"])
	require.NotContains(t, row, "note")
	_, again := c.call(c.me, "POST", runs, "lowered", isolated)
	require.Equal(t, read["id"], again["id"])
	require.Equal(t, "normal", again["level"])
}

// Who allowed a lower level is recorded before the run is there, and without a record there is no run.
func TestLevel_LoweredIsRecorded(t *testing.T) {
	c := openClusters(t)
	book := &ledgertest.Book{}
	c.handlers.Ledger = ledger.Ledger{Teller: book, Installation: "tnt_a"}
	one, _ := c.join()
	one.ServeBelow = "normal"
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	status, made := c.call(c.me, "POST", runs, ids.New("idm"), hi)
	require.Equal(t, 201, status, made)
	require.Empty(t, book.Acts(), "it got its level")

	status, made = c.call(c.me, "POST", runs, ids.New("idm"), isolated)
	require.Equal(t, 201, status, made)
	require.Len(t, book.Acts(), 1)
	act := book.Acts()[0]
	require.Equal(t, ledger.LevelLowered, act.Event.Action)
	require.Equal(t, made["id"], act.End.Targets[0].ID)
	require.Equal(t, "person", act.Event.Actor.Kind)
	said := ledgertest.Attrs(t, act.Event)
	require.Equal(t, []any{"isolated", "normal", made["level_lowered_by"]}, []any{said["asked"], said["level"], said["allowed_by"]})

	book.Refuse(errs.New(tell.NotRecorded))
	c.refused(tell.NotRecorded, 503, c.me, "POST", runs, ids.New("idm"), isolated)
	var count int
	require.NoError(t, c.store.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT count(*) FROM gleipnir_runs"}, &count))
	require.Equal(t, 2, count)
}

func TestLevel_OfTheSettings(t *testing.T) {
	c := openClusters(t)
	one, _ := c.join()
	one.Levels = domain.Levels()
	c.change(one.ID, members.Change{Members: []members.Entry{one}})
	made := func(key string) any {
		status, out := c.call(c.me, "POST", runs, key, unnamed)
		require.Equal(t, 201, status, out)
		return out["level"]
	}
	require.Equal(t, "normal", made("a"))
	c.says.level = "isolated"
	require.Equal(t, "isolated", made("b"))
	require.Equal(t, "normal", made("a"), "an earlier run stays as it is")

	c.says.levels = map[string]string{"*": "normal", "grp_a": "normal,isolated"}
	e := c.refused("level_not_allowed", 403, c.me, "POST", runs, ids.New("idm"), unnamed)
	require.Equal(t, map[string]any{"level": "isolated"}, e["details"])
	c.refused("level_not_allowed", 403, c.me, "POST", runs, ids.New("idm"), isolated)
	status, out := c.call(c.me, "POST", runs, ids.New("idm"), hi)
	require.Equal(t, 201, status, out)
	in := c.issuer.Token(t, map[string]any{"role": "admin", "groups": []string{"grp_a"}})
	status, out = c.call(in, "POST", runs, ids.New("idm"), isolated)
	require.Equal(t, 201, status, out)
}
