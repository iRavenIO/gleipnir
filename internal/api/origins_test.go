package api

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

const (
	scheduler = "kcl_01arz3ndektsv4rrffq69g5fa1"
	second    = "kcl_01arz3ndektsv4rrffq69g5fa2"
)

// program opens the service for a program that may name an origin, and gives its key.
func program(t *testing.T) (*bench, string) {
	t.Helper()
	b := open(t)
	b.place()
	b.says.origins = map[string]string{scheduler: "dagr", second: "other"}
	return b, b.keyOf(scheduler)
}

func (b *bench) keyOf(client string) string {
	return b.issuer.KeyWith(b.t, map[string]any{"client": client}, MayCreate, MayRead, MayControl)
}

func from(origin string) string {
	return `{"kind":"command","image":"standard","command":["true"],"origin":{"id":"` + origin +
		`","schedule":"sch_a","version":3,"confirmed_by":"usr_a","what_sha256":"` + digest + `"}}`
}

const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func closing(origin string) string { return "/gleipnir/v1/origins/" + origin + "/close" }

func (b *bench) count(sql string, args ...any) (n int64) {
	b.t.Helper()
	require.NoError(b.t, b.store.DB.QueryOne(b.t.Context(), rq.Strong, rq.Stmt{SQL: sql, Args: args}, &n))
	return n
}

func TestOrigin_GivesOneRun(t *testing.T) {
	b, key := program(t)
	b.server.Twice(true)
	origin := ids.New("fir")
	status, made := b.call(key, "POST", runs, "", from(origin))
	require.Equal(t, 201, status, made)
	require.Equal(t, map[string]any{"product": "dagr", "id": origin, "schedule": "sch_a", "version": 3.0, "confirmed_by": "usr_a", "what_sha256": digest}, made["origin"])
	// The second one asks for something else, and gets the first run.
	status, again := b.call(key, "POST", runs, "", `{"kind":"command","image":"standard","command":["false"],"origin":{"id":"`+origin+`"}}`)
	require.Equal(t, 200, status, again)
	require.Equal(t, made, again)
	_, listed := b.call(key, "GET", runs+"?origin="+origin, "", "")
	require.Equal(t, []any{made}, listed["runs"])
	_, read := b.call(key, "GET", runs+"/"+made["id"].(string), "", "")
	require.Equal(t, made, read)
	// It has its run, so it cannot be closed.
	status, closed := b.call(key, "PUT", closing(origin), "", "")
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"run": made}, closed)

	// The same id of another program is another origin.
	other := b.keyOf(second)
	_, listed = b.call(other, "GET", runs+"?origin="+origin, "", "")
	require.Empty(t, listed["runs"])
	status, its := b.call(other, "POST", runs, "", from(origin))
	require.Equal(t, 201, status)
	require.NotEqual(t, made["id"], its["id"])
}

func TestOrigin_ClosedForGood(t *testing.T) {
	b, key := program(t)
	b.server.Twice(true)
	origin := ids.New("fir")
	for range 2 {
		status, closed := b.call(key, "PUT", closing(origin), "", "")
		require.Equal(t, 200, status)
		require.Equal(t, map[string]any{"closed": true}, closed)
	}
	b.refused("origin_closed", 409, key, "POST", runs, "", from(origin))
	require.Zero(t, b.count("SELECT COUNT(*) FROM gleipnir_runs"))

	// It is forgotten only when its id is too old for a create.
	b.clock.Add(domain.ClosedFor - time.Second)
	require.NoError(t, b.store.ForgetClosed(t.Context()))
	require.EqualValues(t, 1, b.count("SELECT COUNT(*) FROM gleipnir_origins"))
	b.clock.Add(2 * time.Second)
	require.NoError(t, b.store.ForgetClosed(t.Context()))
	require.Zero(t, b.count("SELECT COUNT(*) FROM gleipnir_origins"))
	b.refused("origin_too_old", 409, b.keyOf(scheduler), "POST", runs, "", from(origin))
}

func TestOrigin_Refused(t *testing.T) {
	b, key := program(t)
	origin := ids.New("fir")
	b.refused("invalid_request", 400, key, "POST", runs, "k", from(origin))
	b.refused("invalid_request", 400, key, "POST", runs, "", hi)
	b.refused("invalid_request", 400, key, "POST", runs, "", from("fir_x"))
	b.refused("invalid_request", 400, key, "POST", runs, "", `{"kind":"command","image":"standard","command":["true"],"origin":{"id":"`+origin+`","product":"other"}}`)
	b.refused("invalid_request", 400, key, "PUT", closing("fir_x"), "", "")
	for _, who := range []string{b.admin(), b.issuer.Key(t, MayCreate, MayRead), b.keyOf("kcl_01arz3ndektsv4rrffq69g5fa3")} {
		b.refused("origin_not_allowed", 403, who, "POST", runs, "", from(origin))
		b.refused("origin_not_allowed", 403, who, "GET", runs+"?origin="+origin, "", "")
		b.refused("origin_not_allowed", 403, who, "PUT", closing(origin), "", "")
	}
	b.clock.Add(-11 * time.Minute)
	early := b.keyOf(scheduler)
	b.refused("origin_too_early", 409, early, "POST", runs, "", from(origin))
	b.refused("origin_too_early", 409, early, "PUT", closing(origin), "", "")
	require.Zero(t, b.count("SELECT COUNT(*) FROM gleipnir_runs"))
	require.Zero(t, b.count("SELECT COUNT(*) FROM gleipnir_origins"))
}

// Many creates and closes at once: every answer names the one run, or every one says closed.
func TestOrigin_AtOnce(t *testing.T) {
	b, key := program(t)
	for range 10 {
		origin := ids.New("fir")
		var work sync.WaitGroup
		said := make(chan string, 8)
		for i := range 8 {
			work.Go(func() {
				if i%4 == 3 {
					_, closed := b.call(key, "PUT", closing(origin), "", "")
					if r, ok := closed["run"].(map[string]any); ok {
						said <- fmt.Sprint(r["id"])
					} else {
						said <- "closed"
					}
					return
				}
				status, made := b.call(key, "POST", runs, "", from(origin))
				if status == 409 {
					said <- "closed"
				} else {
					said <- fmt.Sprint(made["id"])
				}
			})
		}
		work.Wait()
		close(said)
		first := <-said
		for one := range said {
			require.Equal(t, first, one)
		}
		want := int64(1)
		if first == "closed" {
			want = 0
		}
		require.Equal(t, want, b.count("SELECT COUNT(*) FROM gleipnir_runs WHERE origin LIKE ?", "%"+origin+"%"))
	}
}
