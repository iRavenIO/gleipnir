//go:build proof

package controller

import (
	"time"

	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

const (
	// echo is a public host that answers a call with the headers that it got. Only a word that means nothing goes there.
	echo      = "postman-echo.com"
	wordOfKey = "value-of-a-key-for-a-test"
)

// The gateway puts the value of a key into the calls to its host and path. The box has a placeholder, and no other call takes it.
func (i *installation) giveKey(t *testing.T) {
	// The search has the word in two parts, so that it does not find itself.
	program := `w=value-of-a; w=$w-key-for-a-test
call() { curl -s -m 60 "$@"; }
echo "variable: $ECHO_KEY"
echo "found: $( (env; cat /proc/[0-9]*/environ; grep -rs "$w" /etc /run /tmp /var /workspace /home /root) 2>/dev/null | grep -c "$w")"
n=0; for try in 1 2 3; do n=$(call -H "x-proof-key: $ECHO_KEY" https://` + echo + `/headers | grep -c "$w"); [ "$n" = 1 ] && break; sleep 5; done
echo "the host got it: $n"
echo "another path: $(call -H "x-proof-key: $ECHO_KEY" https://` + echo + `/get | grep -c "$w")"
echo "another header: $(call -H "x-other: $ECHO_KEY" https://` + echo + `/headers | grep -c "$w")"
echo "another host: $(call -H "x-proof-key: $ECHO_KEY" https://example.com/ | grep -ci "example domain")"`
	status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": "standard", "command": []string{"sh", "-c", program},
		"keys": []any{map[string]any{"name": "echo", "variable": "ECHO_KEY", "host": echo, "header": "x-proof-key", "methods": []string{"GET"},
			"paths": []string{"/headers"}, "value": wordOfKey}}})
	require.Equal(t, 201, status, out)
	run := out["id"].(string)
	i.until("its end", 8*time.Minute, func() bool {
		is := i.states([]string{run})
		return is[string(domain.Completed)]+is[string(domain.Failed)]+is[string(domain.Interrupted)] == 1
	})
	_, shown := i.call("GET", "runs/"+run, nil)
	require.Equal(t, string(domain.Completed), shown["state"], shown["cause"])
	said, _ := i.output(run)
	require.Regexp(t, `^variable: \S+\nfound: 0\nthe host got it: 1\nanother path: 0\nanother header: 0\nanother host: 0\n$`, said["stdout"])
	for _, kind := range []string{"runs.aviary.iraven.io", "assignments.gleipnir.iraven.io", "secrets", "configmaps"} {
		require.NotContains(t, kubectl(t, "", "get", kind, "-A", "-o", "json"), wordOfKey, kind)
	}
}
