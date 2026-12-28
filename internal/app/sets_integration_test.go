//go:build integration && fakeplace

package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/odin/pkg/ids"
)

const setsPath = "/gleipnir/v1/sets"

// flow creates a set of the stand-in adapter and sends its folder.
func (s *setup) flow(token, scenario, scenarios string) string {
	s.t.Helper()
	folder := s.t.TempDir()
	require.NoError(s.t, os.WriteFile(filepath.Join(folder, "scenarios.txt"), []byte(scenarios), 0o644))
	var in bytes.Buffer
	require.NoError(s.t, archive.Pack(&in, folder))
	request, err := json.Marshal(map[string]any{"kind": "flow", "adapter": "stand-in", "scenario": scenario,
		"inputs": map[string]any{"workspace": map[string]any{"bytes": in.Len(), "sha256": fmt.Sprintf("%x", sha256.Sum256(in.Bytes()))}}})
	require.NoError(s.t, err)
	s.ended(token, s.create(token, 60, "true")) // the place is there now
	status, out := s.call(token, "POST", setsPath, ids.New("idk"), string(request))
	require.Equal(s.t, 201, status, out)
	id := out["id"].(string)
	status, out = s.call(token, "PUT", setsPath+"/"+id+"/inputs/workspace?position=0", "", in.String())
	require.Equal(s.t, 200, status, out)
	return id
}

// set reads a set until it is as asked. Only the limit of the whole test bounds it.
func (s *setup) set(token, id string, is func(state string, lines []any) bool) map[string]any {
	s.t.Helper()
	for {
		status, out := s.call(token, "GET", setsPath+"/"+id, "", "")
		require.Equal(s.t, 200, status)
		running := 0
		for _, l := range out["lines"].([]any) {
			if l.(map[string]any)["state"] == "running" {
				running++
			}
		}
		require.LessOrEqual(s.t, running, 2)
		if is(out["state"].(string), out["lines"].([]any)) {
			return out
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func setIsOver(state string, _ []any) bool {
	return state != "planning" && state != "running" && state != "reporting"
}

func TestSets_AllScenarios_AndARestart(t *testing.T) {
	s := prepare(t)
	s.migrate()
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})

	out := s.set(me, s.flow(me, "all", "a 0 0\nb 0 0\nc 0 0\nd 0 0\ne 0 0\n"), setIsOver)
	require.Equal(t, "completed", out["state"], out["cause"])
	require.Len(t, out["lines"], 5)
	for _, l := range out["lines"].([]any) {
		require.Contains(t, s.result(me, l.(map[string]any)["run"].(string), "patch"), "+the result of "+l.(map[string]any)["name"].(string)+"\n")
	}

	res, report := s.raw(me, "GET", setsPath+"/"+out["id"].(string)+"/report", "", "")
	require.Equal(t, 200, res)
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		require.Contains(t, string(report), `{"scenario":"`+name+`"}`)
	}

	_, before := s.call(me, "GET", runs+"?limit=200", "", "")
	id := s.flow(me, "all", "a 0 0\nb 0 1000\nc 0 0\nd 0 0\n")
	s.set(me, id, func(_ string, lines []any) bool {
		if len(lines) != 4 || lines[1].(map[string]any)["run"] == nil {
			return false
		}
		_, r := s.call(me, "GET", runs+"/"+lines[1].(map[string]any)["run"].(string), "", "")
		return r["state"] == "running"
	})
	follow.stop(t)
	s.start("follow").drain()
	out = s.set(me, id, setIsOver)
	require.Equal(t, "interrupted", out["lines"].([]any)[1].(map[string]any)["state"])
	_, after := s.call(me, "GET", runs+"?limit=200", "", "")
	require.Len(t, after["runs"], len(before["runs"].([]any))+1+6, "a command, the plan, four lines and the report, each once")
}
