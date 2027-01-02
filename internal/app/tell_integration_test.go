//go:build integration && fakeplace

package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/ledger"
	"github.com/iRavenIO/gleipnir/internal/tell"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/version"
	"github.com/iRavenIO/vor/send/sendtest"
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

func TestRuns_AreRecordedInTheLedger(t *testing.T) {
	s := prepare(t)
	vor := sendtest.New(t)
	vor.Audience = s.issuer.Base
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte(sendtest.Token), 0o600))
	s.env = append(s.env, "ODIN_VOR_URL="+vor.URL, "ODIN_VOR_DIR="+filepath.Join(t.TempDir(), "vor"), "ODIN_VOR_TOKEN_FILE="+token)
	entry(t, s.stack.Cache(), cache.Key("odin", "install"), `{"v":1,"state":"installed","version":"`+version.Release+`","products":["gleipnir","vor"]}`)
	// A copy that an earlier test killed keeps its turn to record for half a minute.
	require.NoError(t, s.stack.Cache().Del(t.Context(), cache.Key("gleipnir", "recorder")))
	s.migrate()
	api := s.start("api")
	s.start("follow")
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})
	require.Equal(t, "completed", s.ended(me, s.create(me, 60, "true"))["state"])
	require.Eventually(t, func() bool { return slices.Equal(vor.Actions(), []string{ledger.RunStarted, ledger.RunEnded}) }, 30*time.Second, 50*time.Millisecond)
}
