package api

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/members"
)

const withOutputs = `{"kind":"command","image":"standard","command":["true"],"outputs":["a.txt","b/c.txt"]}`

func hash384(s string) string { sum := sha512.Sum384([]byte(s)); return hex.EncodeToString(sum[:]) }

// piece brings one piece under the number 1.position, and gives the code of the refusal. An empty hash is that of the text.
func (m *controller) piece(run string, position int64, part string, at int, text, hash string) string {
	m.c.t.Helper()
	if hash == "" {
		sum := sha256.Sum256([]byte(text))
		hash = hex.EncodeToString(sum[:])
	}
	path := fmt.Sprintf("/gleipnir/member/v1/runs/%s/1.%d/result/%s/%d", run, position, part, at)
	r, err := http.NewRequestWithContext(m.c.t.Context(), "PUT", m.c.url+path, strings.NewReader(text))
	require.NoError(m.c.t, err)
	r.Header.Set("Gleipnir-Member-Key", m.key)
	r.Header.Set("Gleipnir-Piece-SHA256", hash)
	res, err := http.DefaultClient.Do(r)
	require.NoError(m.c.t, err)
	defer func() { _ = res.Body.Close() }()
	var raw json.RawMessage
	require.NoError(m.c.t, json.NewDecoder(res.Body).Decode(&raw))
	apitest.Answer(m.c.t, "PUT", path, res.StatusCode, raw)
	var e struct{ Error struct{ Code string } }
	require.NoError(m.c.t, json.Unmarshal(raw, &e))
	return e.Error.Code
}

func (m *controller) whole(run string, position int64, part, text string) string {
	m.c.t.Helper()
	return m.ask("POST", fmt.Sprintf("runs/%s/1.%d/result/%s", run, position, part), map[string]any{"bytes": len(text), "sha384": hash384(text)}, nil)
}

// withNeeds makes n runs that the member has and whose needs it fetched.
func (c *clusters) withNeeds(m *controller, who string, n int, body string) []string {
	c.t.Helper()
	made := c.ask(who, n, body)
	_, code := m.take(n)
	require.Empty(c.t, code)
	for i, id := range made {
		require.Empty(c.t, m.place(id, int64(i+1)))
		require.Empty(c.t, m.ask("GET", "runs/"+id+"/1."+strconv.Itoa(i+1)+"/needs", nil, nil))
	}
	return made
}

func TestMemberResult(t *testing.T) {
	c := openClusters(t)
	c.server.Twice(true)
	me := c.person()
	m, _ := c.controller(true)
	id := c.withNeeds(m, me, 1, withOutputs)[0]
	code, _ := m.tell(id, 1, "running", "")
	require.Empty(t, code)

	require.Empty(t, m.piece(id, 1, "0", 0, "diff ", ""))
	require.Equal(t, "wrong_position", m.whole(id, 1, "0", "diff --git"))
	require.Empty(t, m.piece(id, 1, "0", 5, "--nonsense", ""))
	require.Empty(t, m.piece(id, 1, "0", 5, "--git", ""), "a later piece takes the place of the first")
	require.Empty(t, m.piece(id, 1, "0", 5, "--git", ""))
	require.Empty(t, m.whole(id, 1, "0", "diff --git"))
	require.Empty(t, m.whole(id, 1, "0", "diff --git"), "a repeat")
	require.Equal(t, "invalid_request", m.whole(id, 1, "0", "another"), "the first one stands")
	// The first output was not made, and the second one is empty.
	require.Empty(t, m.whole(id, 1, "2", ""))

	status, _ := c.call(me, "GET", runs+"/"+id+"/result", "", "")
	require.Equal(t, 409, status, "the run has not ended")
	code, _ = m.tell(id, 1, "completed", "The command ended with the status 0.", 0)
	require.Empty(t, code)
	require.Equal(t, "not_placed", m.piece(id, 1, "1", 0, "late", ""))
	require.Equal(t, "not_placed", m.whole(id, 1, "1", ""))

	status, out := c.call(me, "GET", runs+"/"+id+"/result", "", "")
	require.Equal(t, 200, status, out)
	require.Equal(t, hash384("diff --git"), out["patch"].(map[string]any)["sha384"])
	require.Len(t, out["outputs"], 1)
	require.Equal(t, "b/c.txt", out["outputs"].([]any)[0].(map[string]any)["name"])
	r, err := http.NewRequestWithContext(t.Context(), "GET", c.url+runs+"/"+id+"/result/patch", nil)
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+me)
	res, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	got := make([]byte, 20)
	n, _ := res.Body.Read(got)
	require.Equal(t, "diff --git", string(got[:n]))
	for _, k := range c.files.Keys() {
		require.NotContains(t, k, "result-pieces", "the pieces are gone")
	}
}

func TestMemberResult_Refused(t *testing.T) {
	c := openClusters(t)
	me := c.person()
	m, _ := c.controller(true)
	id := c.withNeeds(m, me, 1, withOutputs)[0]
	require.Equal(t, "not_placed", m.piece(id, 2, "0", 0, "a", ""))
	for name, try := range map[string]func() string{
		"another hash":    func() string { return m.piece(id, 1, "0", 0, "a", strings.Repeat("0", 64)) },
		"no such output":  func() string { return m.piece(id, 1, "3", 0, "a", "") },
		"a strange part":  func() string { return m.piece(id, 1, "01", 0, "a", "") },
		"before the part": func() string { return m.piece(id, 1, "0", -1, "a", "") },
		"nothing":         func() string { return m.piece(id, 1, "0", 0, "", "") },
		"behind the most": func() string { return m.piece(id, 1, "0", domain.MostOutputs, "a", "") },
		"too large": func() string {
			return m.ask("POST", "runs/"+id+"/1.1/result/1", map[string]any{"bytes": domain.MostOutputs + 1, "sha384": hash384("")}, nil)
		},
	} {
		require.Equal(t, "invalid_request", try(), name)
	}
	require.Equal(t, "wrong_position", m.whole(id, 1, "0", "a"), "the piece with another hash is not kept")

	// The bytes are there, and the whole has another hash.
	require.Empty(t, m.piece(id, 1, "0", 0, "a", ""))
	require.Equal(t, "invalid_request", m.whole(id, 1, "0", "b"))
	require.NotContains(t, c.files.Keys(), files.Result(files.Of(id), 0))
	require.Empty(t, m.whole(id, 1, "0", "a"), "it can be told again")

	// The object store is away for a moment.
	require.Empty(t, m.piece(id, 1, "1", 0, "xy", ""))
	c.files.Refuse(1)
	require.Equal(t, "store_unavailable", m.whole(id, 1, "1", "xy"))
	c.files.Cut(1)
	require.Equal(t, "store_unavailable", m.whole(id, 1, "1", "xy"))
	require.Empty(t, m.whole(id, 1, "1", "xy"))
}

// What runs goes on in a new round, so its result comes under the old number.
func TestMemberResult_OfAnOlderRound(t *testing.T) {
	c := openClusters(t)
	me := c.person()
	m, _ := c.controller(true)
	id := c.withNeeds(m, me, 1, withOutputs)[0]
	c.change("", members.Change{NewRound: true})
	require.Empty(t, m.piece(id, 1, "0", 0, "a", ""))
	require.Empty(t, m.whole(id, 1, "0", "a"))
}
