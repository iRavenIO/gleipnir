//go:build integration && fakeplace

package app

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/tell"
	"github.com/iRavenIO/odin/pkg/queue"
)

func TestRuns_AreToldOnTheQueue(t *testing.T) {
	s := prepare(t)
	s.stack.Tenant = s.issuer.Tenant
	q := s.stack.Queue()
	require.NoError(t, q.EnsureStreams(t.Context()))
	var mu sync.Mutex
	said := map[string][]string{}
	for _, subject := range []string{tell.Started, tell.Ended} {
		require.NoError(t, q.Follow(t.Context(), subject, func(m queue.Message) {
			var data struct{ Run, State string }
			if json.Unmarshal(m.Data, &data) == nil {
				mu.Lock()
				defer mu.Unlock()
				said[data.Run] = append(said[data.Run], strings.TrimSpace(m.Type+" "+data.State))
			}
		}))
	}
	s.migrate()
	api := s.start("api")
	s.start("follow")
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})
	id := s.create(me, 60, "exit 7")
	require.Equal(t, "failed", s.ended(me, id)["state"])
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(said[id]) == 2
	}, 15*time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"gleipnir.run.started", "gleipnir.run.ended failed"}, said[id])
}
