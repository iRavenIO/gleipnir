//go:build integration && fakeplace

// The tests that need the tables in rqlite are all in this package, because the names of the tables are fixed. They run
// one after the other. A test that finds tables of Gleipnir does not run.
package app

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/apitest"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
)

const tables = `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gleipnir\_%' ESCAPE '\' ORDER BY name`

type setup struct {
	stack   *testkit.Env
	t       *testing.T
	db      *rq.DB
	issuer  *testkit.Issuer
	program string
	env     []string
	url     string
}

// prepare builds the program and gives it empty tables, which are removed after the test.
func prepare(t *testing.T) *setup {
	t.Helper()
	stack := testkit.Stack(t)
	s := &setup{t: t, stack: stack, db: stack.DB()}
	if found := s.read(tables); len(found) != 0 {
		t.Skipf("NOT RUN: the stack already holds %d tables of Gleipnir", len(found))
	}
	t.Cleanup(func() {
		for _, name := range s.read(tables) {
			_, err := s.db.Exec(context.Background(), rq.Stmt{SQL: "DROP TABLE IF EXISTS " + name})
			require.NoError(t, err)
		}
	})
	store := stack.Cache()
	s.issuer = testkit.NewIssuer(t, store, clock.System{})
	installed(t, store)
	// The tables are new, so the head of an earlier key would say that the database was put back.
	forget := func() { require.NoError(t, store.Del(context.Background(), "gleipnir:live:members")) }
	forget()
	t.Cleanup(forget)
	s.program = filepath.Join(t.TempDir(), "gleipnir")
	out, err := exec.Command("go", "build", "-tags=fakeplace", "-o", s.program, "../../cmd/gleipnir").CombinedOutput()
	require.NoError(t, err, string(out))
	name := stack.Var("ODIN_NAME")
	if _, err := instance.Parse(name); err != nil {
		t.Fatal(err)
	}
	s.env = []string{"PATH=/usr/local/bin:/usr/bin:/bin", "ODIN_NAME=" + name, "ODIN_BASE_URL=" + s.issuer.Base,
		"ODIN_TENANT_ID=" + s.issuer.Tenant, "ODIN_GLEIPNIR_DB_URL=" + stack.Var("ODIN_ODIN_DB_URL"),
		"ODIN_CACHE_URL=" + stack.Var("ODIN_CACHE_URL"), "GLEIPNIR_PLACE=fake",
		"ODIN_QUEUE_URL=" + stack.Var("ODIN_QUEUE_URL"), "ODIN_KEYSERVICE_URL=" + stack.Var("ODIN_KEYSERVICE_URL"),
		"ODIN_KEYSERVICE_TOKEN_FILE=" + stack.KeyServiceTokenFile()}
	s.settings(store)
	return s
}

// installed writes the entry of an installation that is set up, and puts back what was there.
func installed(t *testing.T, store cache.Client) {
	t.Helper()
	entry(t, store, cache.Key("odin", "install"), `{"v":1,"state":"installed"}`)
}

func entry(t *testing.T, store cache.Client, key, value string) {
	t.Helper()
	ctx := context.Background()
	was, found, err := store.Get(ctx, key)
	require.NoError(t, err)
	t.Cleanup(func() {
		if found {
			require.NoError(t, store.Set(ctx, key, was, 0))
		} else {
			require.NoError(t, store.Del(ctx, key))
		}
	})
	require.NoError(t, store.Set(ctx, key, value, 0))
}

// settings writes the entry that names the object store of the stack, as Odin does, and empties it after the test.
func (s *setup) settings(store cache.Client) {
	s.t.Helper()
	stack := s.stack
	stack.Tenant = s.issuer.Tenant
	key, err := sealer.OpenWithTokenFile(stack.Var("ODIN_KEYSERVICE_URL"), stack.KeyServiceTokenFile(), stack.Name())
	require.NoError(s.t, err)
	secret, err := key.Seal(s.t.Context(), "odin-gleipnir-settings", []byte(stack.Var("DEV_OBJECT_STORE_SECRET_KEY")), "settings/"+objectStore+"secret_key")
	require.NoError(s.t, err)
	values := map[string]any{}
	for name, v := range map[string]any{"endpoint": stack.Var("DEV_OBJECT_STORE_ENDPOINT"), "region": stack.Var("DEV_OBJECT_STORE_REGION"),
		"bucket": stack.Var("DEV_OBJECT_STORE_BUCKET"), "access_key": stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"),
		"secret_key": map[string]any{"sealed": secret}, "path_style": true, "conditional_writes": true} {
		values[objectStore+name] = map[string]any{"value": v, "version": 1}
	}
	raw, err := json.Marshal(map[string]any{"v": 1, "values": values})
	require.NoError(s.t, err)
	entry(s.t, store, cache.Key("odin", "settings", product), string(raw))
	objects := stack.Blob(product)
	s.t.Cleanup(func() { require.NoError(s.t, files.RemoveAll(context.Background(), objects, "")) })
}

func (s *setup) read(sql string) (out []string) {
	s.t.Helper()
	rows, err := s.db.Query(context.Background(), rq.Strong, rq.Stmt{SQL: sql})
	require.NoError(s.t, err)
	for rows.Next() {
		var v string
		require.NoError(s.t, rows.Scan(&v))
		out = append(out, v)
	}
	return out
}

func (s *setup) migrate() {
	s.t.Helper()
	cmd := exec.Command(s.program, "migrate")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(s.t, err, string(out))
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

type service struct {
	cmd              *exec.Cmd
	public, internal string
	lines            *bufio.Scanner
	log, faults      strings.Builder
	// read is closed when all the log is in log, for a service that is drained.
	read chan struct{}
}

// account is the file with the token of an account of the development stack.
func (s *setup) account(variable string) string {
	s.t.Helper()
	return filepath.Join(filepath.Dir(s.stack.KeyServiceTokenFile()), filepath.Base(s.stack.Var(variable)))
}

// start runs a service and returns once it says that it is ready.
func (s *setup) start(name string) *service {
	s.t.Helper()
	v := &service{cmd: exec.Command(s.program, name), public: freeAddress(s.t), internal: freeAddress(s.t)}
	// Each service has the rights of its own account at the key service.
	account := map[string]string{"api": "DEV_GLEIPNIR_TOKEN_FILE", "follow": "DEV_GLEIPNIR_FOLLOW_TOKEN_FILE"}[name]
	v.cmd.Env = append(slices.Clone(s.env), "ODIN_KEYSERVICE_TOKEN_FILE="+s.account(account), "ODIN_HTTP_ADDR="+v.public, "ODIN_INTERNAL_ADDR="+v.internal)
	pipe, err := v.cmd.StdoutPipe()
	require.NoError(s.t, err)
	v.cmd.Stderr = &v.faults
	require.NoError(s.t, v.cmd.Start())
	s.t.Cleanup(func() { _ = v.cmd.Process.Kill() })
	v.lines = bufio.NewScanner(pipe)
	for !strings.Contains(v.log.String(), `"service.ready"`) {
		require.True(s.t, v.lines.Scan(), "the service ended:\n%s%s", v.log.String(), v.faults.String())
		v.log.WriteString(v.lines.Text() + "\n")
	}
	return v
}

// drain reads the log on, so that the service is never held up by it.
func (v *service) drain() {
	v.read = make(chan struct{})
	go func() {
		defer close(v.read)
		for v.lines.Scan() {
			v.log.WriteString(v.lines.Text() + "\n")
		}
	}()
}

// stop ends a service as a cluster does.
func (v *service) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, v.cmd.Process.Signal(syscall.SIGTERM))
	if v.read != nil {
		<-v.read
	} else {
		for v.lines.Scan() {
			v.log.WriteString(v.lines.Text() + "\n")
		}
	}
	require.NoError(t, v.cmd.Wait(), "%s%s", v.log.String(), v.faults.String())
}

// call sends a request, and sends it again when there were too many.
func (s *setup) call(token, method, path, key, body string) (int, map[string]any) {
	s.t.Helper()
	status, raw := s.raw(token, method, path, key, body)
	var out map[string]any
	require.NoError(s.t, json.Unmarshal(raw, &out), string(raw))
	return status, out
}

func (s *setup) raw(token, method, path, key, body string) (int, []byte) {
	s.t.Helper()
	for {
		r, err := http.NewRequestWithContext(s.t.Context(), method, s.url+path, strings.NewReader(body))
		require.NoError(s.t, err)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		res, err := http.DefaultClient.Do(r)
		require.NoError(s.t, err)
		raw, err := io.ReadAll(res.Body)
		require.NoError(s.t, errors.Join(err, res.Body.Close()))
		apitest.Answer(s.t, method, path, res.StatusCode, raw)
		if res.StatusCode != http.StatusTooManyRequests {
			return res.StatusCode, raw
		}
		time.Sleep(time.Second)
	}
}

const runs = "/gleipnir/v1/runs"

func body(t *testing.T, seconds int, script string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"kind": "command", "level": "normal", "image": "standard", "command": []string{"sh", "-c", script},
		"limits": map[string]int{"time_seconds": seconds}})
	require.NoError(t, err)
	return string(b)
}

func (s *setup) create(token string, seconds int, script string) string {
	s.t.Helper()
	return s.send(token, body(s.t, seconds, script))
}

func (s *setup) send(token, request string) string {
	s.t.Helper()
	// The place is made by the first look of follow, which the first create may precede.
	for {
		status, out := s.call(token, "POST", runs, ids.New("idk"), request)
		if status == 201 {
			return out["id"].(string)
		}
		require.Equal(s.t, 503, status, out)
		time.Sleep(50 * time.Millisecond)
	}
}

// until reads a run until it is in one of the states. Only the limit of the whole test bounds it.
func (s *setup) until(token, id string, states ...string) map[string]any {
	s.t.Helper()
	for {
		status, out := s.call(token, "GET", runs+"/"+id, "", "")
		require.Equal(s.t, 200, status)
		if slices.Contains(states, out["state"].(string)) {
			return out
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (s *setup) ended(token, id string) map[string]any {
	s.t.Helper()
	return s.until(token, id, "completed", "failed", "interrupted")
}

type event struct {
	Position int64
	Type     string
	State    string
	Data     []byte
}

func (s *setup) output(token, id string) string {
	s.t.Helper()
	_, out := s.call(token, "GET", runs+"/"+id+"/events", "", "")
	raw, err := json.Marshal(out["events"])
	require.NoError(s.t, err)
	var events []event
	require.NoError(s.t, json.Unmarshal(raw, &events))
	var text []byte
	for i, e := range events {
		require.EqualValues(s.t, i+1, e.Position)
		text = append(text, e.Data...)
	}
	return string(text)
}

func TestMigrate_TwiceIsSame(t *testing.T) {
	s := prepare(t)
	s.migrate()
	first := s.read(tables)
	require.Len(t, first, 18)
	s.migrate()
	require.Equal(t, first, s.read(tables))
}

func TestRuns_FromTheQueueToTheirEnd(t *testing.T) {
	s := prepare(t)
	s.migrate()
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	s.url = "http://" + api.public
	for path, status := range map[string]int{"http://" + follow.internal + "/healthz": 200, "http://" + follow.internal + "/readyz": 200,
		"http://" + follow.internal + "/metrics": 200, "http://" + api.public + "/readyz": 404} {
		answer, err := http.Get(path)
		require.NoError(t, err)
		require.NoError(t, answer.Body.Close())
		require.Equal(t, status, answer.StatusCode, path)
	}
	me := s.issuer.Token(t, map[string]any{"role": "admin"})

	id := s.create(me, 60, "echo hi")
	require.Equal(t, "completed", s.ended(me, id)["state"])
	require.Equal(t, "hi\n", s.output(me, id))

	r := s.ended(me, s.create(me, 60, "exit 7"))
	require.Equal(t, "failed", r["state"])
	require.Equal(t, "The command ended with the status 7.", r["cause"])

	// A process that left the group of the command ends with it too. The mark of the run is in its environment.
	id = s.create(me, 2, "setsid sleep 987654 & sleep 987654")
	r = s.ended(me, id)
	require.Equal(t, "interrupted", r["state"])
	require.Equal(t, "The run reached its time limit of 2 seconds and was ended.", r["cause"])
	require.NotContains(t, processes(t), "sleep 987654")

	status, one := s.call(me, "POST", runs, "same", body(t, 60, "echo same"))
	require.Equal(t, 201, status)
	status, two := s.call(me, "POST", runs, "same", body(t, 60, "echo same"))
	require.Equal(t, 201, status)
	require.Equal(t, one["id"], two["id"])
	status, _ = s.call(me, "POST", runs, "same", body(t, 60, "echo other"))
	require.Equal(t, 409, status)
	s.ended(me, one["id"].(string))
	require.Equal(t, "same\n", s.output(me, one["id"].(string)))

	id = s.create(me, 600, "sleep 987653")
	s.until(me, id, "running")
	for range 2 {
		status, _ = s.call(me, "POST", runs+"/"+id+"/stop", "", "")
		require.Equal(t, 200, status)
	}
	r = s.ended(me, id)
	require.Equal(t, "interrupted", r["state"])
	require.Equal(t, "The run was stopped by its owner.", r["cause"])
	require.NotContains(t, processes(t), "sleep 987653")
	status, _ = s.call(me, "POST", runs+"/"+id+"/stop", "", "")
	require.Equal(t, 200, status)

	other, plain := s.issuer.Token(t, map[string]any{"role": "admin"}), s.issuer.Token(t, nil)
	for _, route := range [][2]string{{"GET", runs + "/" + id}, {"POST", runs + "/" + id + "/stop"}, {"GET", runs + "/" + id + "/events"}} {
		status, _ = s.call(other, route[0], route[1], "", "")
		require.Equal(t, 404, status)
		status, _ = s.call(plain, route[0], route[1], "", "")
		require.Equal(t, 403, status)
	}
	for _, method := range []string{"GET", "POST"} {
		status, _ = s.call(plain, method, runs, "a", body(t, 60, "true"))
		require.Equal(t, 403, status)
	}

	id = s.create(me, 600, "sleep 987652")
	s.until(me, id, "running")
	follow.stop(t)
	r = s.ended(me, id)
	require.Equal(t, "interrupted", r["state"])
	require.Equal(t, "The runner was shut down, and the run was ended with it.", r["cause"])
	require.NotContains(t, processes(t), "sleep 987652")
	require.NotContains(t, follow.log.String()+follow.faults.String(), "987652")
}

func processes(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("ps", "-A", "-o", "args").Output()
	require.NoError(t, err)
	return string(out)
}
