package api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
)

func withFolder(folder string, outputs string) string {
	sum := sha256.Sum256([]byte(folder))
	return strings.TrimSuffix(hi, "}") + fmt.Sprintf(`,"inputs":{"workspace":{"bytes":%d,"sha256":"%s"}},"outputs":[%s]}`, len(folder), hex.EncodeToString(sum[:]), outputs)
}

func (b *bench) create(token, body string) string {
	b.t.Helper()
	status, out := b.call(token, "POST", runs, ids.New("idk"), body)
	require.Equal(b.t, 201, status, out)
	return out["id"].(string)
}

// goOn moves a run on, as its follower does.
func (b *bench) goOn(id string, states ...domain.State) {
	b.t.Helper()
	events, err := b.store.Events(b.t.Context(), id, 0, 200)
	require.NoError(b.t, err)
	from, position, follower := events[len(events)-1].State, int64(len(events)), "cpy_a"
	if from == domain.Queued {
		follower = ""
	}
	for _, to := range states {
		position++
		cause := ""
		if to.Ended() {
			cause = "An end."
		}
		require.NoError(b.t, b.store.Move(b.t.Context(), store.Move{Run: id, From: from, To: to, Follower: follower, Next: "cpy_a", Cause: cause, Position: position}))
		from, follower = to, "cpy_a"
	}
}

func TestInputs_InPartsAndAgain(t *testing.T) {
	b := open(t)
	b.place()
	b.server.Twice(true)
	me := b.admin()
	id := b.create(me, withFolder("abcdef", ""))
	at := runs + "/" + id + "/inputs/workspace"
	have := func(want float64, status int, out map[string]any) {
		t.Helper()
		require.Equal(t, 200, status, out)
		require.Equal(t, map[string]any{"bytes": want, "declared_bytes": 6.0}, out)
	}
	put := func(position, text string) (int, map[string]any) {
		t.Helper()
		return b.call(me, "PUT", at+"?position="+position, "", text)
	}
	status, out := b.call(me, "GET", at, "", "")
	have(0, status, out)
	status, out = put("0", "ab")
	have(2, status, out)
	status, out = put("2", "cd")
	have(4, status, out)
	status, out = put("2", "cd")
	have(4, status, out)
	for position, text := range map[string]string{"2": "cX", "1": "bc", "5": "f", "0": "a"} {
		e := b.refused("wrong_position", 409, me, "PUT", at+"?position="+position, "", text)
		require.Equal(t, map[string]any{"bytes": 4.0}, e["details"])
	}
	for position, text := range map[string]string{"4": "efg", "-1": "a", "": "a", "x": "a", "7": "a"} {
		b.refused("invalid_request", 400, me, "PUT", at+"?position="+position, "", text)
	}
	b.refused("invalid_request", 400, me, "PUT", at+"?position=4", "", "")
	status, out = put("4", "ef")
	have(6, status, out)
	require.Len(t, b.files.Keys(), 3)

	b.goOn(id, domain.Preparing, domain.Waiting, domain.Starting)
	status, out = put("4", "ef")
	have(6, status, out)
	parts, err := b.store.Parts(t.Context(), id, domain.Workspace)
	require.NoError(t, err)
	require.Len(t, parts, 3)
}

func TestInputs_Refused(t *testing.T) {
	b := open(t)
	b.place()
	me, other := b.admin(), b.admin()
	id, without := b.create(me, withFolder("abcdef", "")), b.create(me, hi)
	for _, at := range []string{runs + "/" + id + "/inputs/other", runs + "/" + without + "/inputs/workspace"} {
		b.refused("not_found", 404, me, "GET", at, "", "")
		b.refused("not_found", 404, me, "PUT", at+"?position=0", "", "a")
	}
	at := runs + "/" + id + "/inputs/workspace"
	b.refused("not_found", 404, other, "GET", at, "", "")
	b.refused("not_found", 404, other, "PUT", at+"?position=0", "", "a")
	b.files.Down(true)
	b.refused("store_unavailable", 503, me, "PUT", at+"?position=0", "", "ab")
	b.files.Down(false)
	b.goOn(id, domain.Preparing, domain.Waiting, domain.Failed)
	b.refused("inputs_closed", 409, me, "PUT", at+"?position=0", "", "ab")
	require.Empty(t, b.files.Keys())
}

// The run goes on, or another request brings a part, while the bytes are on their way.
func TestInputs_OvertakenPart_LeavesNothing(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	id := b.create(me, withFolder("abcdef", ""))
	at := runs + "/" + id + "/inputs/workspace?position=0"
	slow := func(text string, meanwhile func()) *http.Response {
		r, w := io.Pipe()
		q, err := http.NewRequestWithContext(t.Context(), "PUT", b.url+at, r)
		require.NoError(t, err)
		q.ContentLength = int64(len(text))
		q.Header.Set("Authorization", "Bearer "+me)
		go func() {
			_, _ = io.WriteString(w, text[:1])
			meanwhile()
			_, _ = io.WriteString(w, text[1:])
			_ = w.Close()
		}()
		res, err := http.DefaultClient.Do(q)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		return res
	}
	// The part of the other request is sent once this one has been looked at, or before: both give the same answers.
	require.Equal(t, 409, slow("abc", func() { b.call(me, "PUT", at, "", "ab") }).StatusCode)
	require.Equal(t, 200, slow("ab", func() {}).StatusCode)
	require.Len(t, b.files.Keys(), 1)
	id = b.create(me, withFolder("abcdef", ""))
	at = runs + "/" + id + "/inputs/workspace?position=0"
	require.Equal(t, 409, slow("abc", func() { b.goOn(id, domain.Preparing, domain.Waiting, domain.Interrupted) }).StatusCode)
	require.Len(t, b.files.Keys(), 1)
}

func (b *bench) bytes(token, path string) (*http.Response, string) {
	b.t.Helper()
	r, err := http.NewRequestWithContext(b.t.Context(), "GET", b.url+path, nil)
	require.NoError(b.t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(r)
	require.NoError(b.t, err)
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	require.NoError(b.t, err)
	return res, string(raw)
}

// A client that asks ten minutes after the end gets all of it, and one that asks after thirty days learns that it is gone.
func TestResult_LongAfterTheEnd(t *testing.T) {
	b := open(t)
	b.place()
	user := ids.New("usr")
	token := func() string { return b.issuer.Token(t, map[string]any{"role": "admin", "sub": user}) }
	me := token()
	id := b.create(me, withFolder("abcdef", `"logs/a b","none","report"`))
	at := runs + "/" + id + "/result"
	b.goOn(id, domain.Preparing, domain.Starting, domain.Running)
	b.refused("run_not_ended", 409, me, "GET", at, "", "")
	b.refused("run_not_ended", 409, me, "GET", at+"/patch", "", "")
	big := strings.Repeat("x", 5<<20)
	var events []domain.Event
	for i, text := range []string{"hi", big, big, "end"} {
		e := domain.Event{Position: int64(5 + i), Type: domain.EventOutput, Stream: "stdout", Data: []byte(text), InStore: text == big}
		if e.InStore {
			require.NoError(t, b.files.Put(t.Context(), files.Output(files.Of(id), e.Position), strings.NewReader(text), int64(len(text))))
		}
		events = append(events, e)
	}
	require.NoError(t, b.store.Append(t.Context(), id, "cpy_a", events))
	b.goOnFrom(id, domain.Running, 9, domain.Ending)
	sum := strings.Repeat("a", 96)
	require.NoError(t, b.store.KeepResult(t.Context(), id, "cpy_a", []domain.ResultPart{
		{Number: 0, Name: "patch", Bytes: 0, SHA384: sum}, {Number: 1, Name: "logs/a b", Bytes: 3, SHA384: sum}, {Number: 2, Name: "report", Bytes: 1, SHA384: sum}}))
	require.NoError(t, b.files.Put(t.Context(), files.Result(files.Of(id), 1), strings.NewReader("log"), 3))
	b.goOnFrom(id, domain.Ending, 10, domain.Completed)

	b.clock.Add(10 * time.Minute)
	me = token()
	status, out := b.call(me, "GET", at, "", "")
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"end": "completed", "cause": "An end.", "patch": map[string]any{"bytes": 0.0, "sha384": sum},
		"outputs": []any{map[string]any{"name": "logs/a b", "bytes": 3.0, "sha384": sum}, map[string]any{"name": "report", "bytes": 1.0, "sha384": sum}}}, out)
	res, text := b.bytes(me, at+"/logs/a%20b")
	require.Equal(t, "log", text)
	require.Equal(t, "attachment", res.Header.Get("Content-Disposition"))
	require.Equal(t, "application/octet-stream", res.Header.Get("Content-Type"))
	require.Equal(t, "nosniff", res.Header.Get("X-Content-Type-Options"))
	res, text = b.bytes(me, at+"/patch")
	require.Equal(t, 200, res.StatusCode)
	require.Empty(t, text)
	b.refused("not_found", 404, me, "GET", at+"/none", "", "")
	b.refused("store_unavailable", 503, me, "GET", at+"/report", "", "")
	b.refused("not_found", 404, b.admin(), "GET", at, "", "")
	b.refused("not_found", 404, b.admin(), "GET", at+"/patch", "", "")

	// All output comes, over more than one page although the limit is not reached.
	var said strings.Builder
	pages := 0
	for after := 0.0; ; pages++ {
		_, page := b.call(me, "GET", fmt.Sprintf("%s/%s/events?after=%.0f&limit=200", runs, id, after), "", "")
		list := page["events"].([]any)
		if len(list) == 0 {
			break
		}
		for _, v := range list {
			e := v.(map[string]any)
			require.Equal(t, after+1, e["position"])
			after++
			if e["type"] == "output" {
				require.NotContains(t, e, "bytes")
				raw, err := base64.StdEncoding.DecodeString(e["data"].(string))
				require.NoError(t, err)
				said.Write(raw)
			}
		}
	}
	require.Equal(t, 2, pages)
	require.True(t, said.String() == "hi"+big+big+"end")

	b.clock.Add(domain.KeepFiles)
	me = token()
	b.refused("result_removed", 410, me, "GET", at, "", "")
	b.refused("result_removed", 410, me, "GET", at+"/patch", "", "")
}

func (b *bench) goOnFrom(id string, from domain.State, position int64, to domain.State) {
	b.t.Helper()
	cause := ""
	if to.Ended() {
		cause = "An end."
	}
	require.NoError(b.t, b.store.Move(b.t.Context(), store.Move{Run: id, From: from, To: to, Follower: "cpy_a", Next: "cpy_a", Cause: cause, Position: position}))
}

// A run whose runner was lost has an end and no result.
func TestResult_NothingKept(t *testing.T) {
	b := open(t)
	b.place()
	me := b.admin()
	id := b.create(me, hi)
	b.goOn(id, domain.Preparing, domain.Interrupted)
	status, out := b.call(me, "GET", runs+"/"+id+"/result", "", "")
	require.Equal(t, 200, status)
	require.Nil(t, out["patch"])
	require.Empty(t, out["outputs"])
	b.refused("not_found", 404, me, "GET", runs+"/"+id+"/result/patch", "", "")
}
