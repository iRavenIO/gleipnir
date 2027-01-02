package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/client"
	ctl "github.com/iRavenIO/gleipnir/internal/controller"
)

// core is a stand-in for the core of the base, for the one run of a test.
type core struct {
	mu      sync.Mutex
	files   []byte
	parts   map[string][]byte
	stopped int
	// fail lets the next calls fail, and unknown lets the core not know the run yet.
	fail, unknown int
	stop          context.CancelFunc
	// program is what the run writes. Without one, its output is over at once.
	program *writer
	// log is what the gateway of the run wrote down. While open is set more can come, and cut breaks the connection after that many events.
	log  []client.Event
	open bool
	cut  int
	// secrets are what the gateway of the run was given, and sealed the run that they were sealed to.
	secrets map[string]string
	asked   []client.Secret
	sealed  string
	// follows is how many logs are followed now, and closed how many sessions have ended.
	follows, closed int
}

// line is one session with the core. It has two connections, as many as there is room for runs. The client of the base has four.
type line struct {
	*core
	connections chan struct{}
}

func (c *core) line() *line { return &line{c, make(chan struct{}, 2)} }

func (l *line) Close() { l.set(func() { l.closed++ }) }

func (l *line) Events(ctx context.Context, id string, after int64, take func(client.Event) error) error {
	l.connections <- struct{}{}
	l.set(func() { l.follows++ })
	defer func() { l.set(func() { l.follows-- }); <-l.connections }()
	return l.core.Events(ctx, id, after, take)
}

func (l *line) Stop(ctx context.Context, id string) (client.Run, error) {
	select {
	case l.connections <- struct{}{}:
	case <-ctx.Done():
		return client.Run{}, ctx.Err()
	}
	defer func() { <-l.connections }()
	return l.core.Stop(ctx, id)
}

func (c *core) SendSecrets(_ context.Context, to client.Run, secrets []client.Secret, values map[string][]byte) error {
	done, err := c.call(to.ID)
	if err != nil {
		return err
	}
	defer done()
	c.asked, c.sealed, c.secrets = secrets, to.RequestDigest(), map[string]string{}
	for name, v := range values {
		c.secrets[name] = string(v)
	}
	return nil
}

func (c *core) call(id string) (func(), error) {
	c.mu.Lock()
	switch {
	case id != "run_A":
		c.mu.Unlock()
		return nil, errors.New("another run")
	case c.unknown > 0:
		c.unknown--
		c.mu.Unlock()
		return nil, &client.Error{Code: "run_not_found"}
	case c.fail > 0:
		c.fail--
		c.mu.Unlock()
		return nil, errors.New("the relay is away")
	}
	return c.mu.Unlock, nil
}

func (c *core) SendInput(_ context.Context, id, name string, in client.Input) error {
	done, err := c.call(id)
	if err != nil {
		return err
	}
	defer done()
	if name != "files" {
		return errors.New("another input")
	}
	c.files, err = io.ReadAll(io.NewSectionReader(in.Content, 0, in.Bytes))
	return err
}

func (c *core) Result(_ context.Context, id string) (client.Result, error) {
	done, err := c.call(id)
	if err != nil {
		return client.Result{}, err
	}
	defer done()
	var out client.Result
	for name, b := range c.parts {
		out.Parts = append(out.Parts, client.Part{Part: name, Bytes: int64(len(b))})
	}
	return out, nil
}

func (c *core) FetchPart(_ context.Context, id string, p client.Part, to string) error {
	done, err := c.call(id)
	if err != nil {
		return err
	}
	defer done()
	f, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(c.parts[p.Part])
	return errors.Join(err, f.Close())
}

func (c *core) Stop(_ context.Context, id string) (client.Run, error) {
	done, err := c.call(id)
	if err != nil {
		return client.Run{}, err
	}
	defer done()
	c.stopped++
	return client.Run{}, nil
}

func (c *core) Get(_ context.Context, id string) (client.Run, error) {
	done, err := c.call(id)
	if err != nil {
		return client.Run{}, err
	}
	defer done()
	return client.Run{}, nil
}

func (c *core) Events(ctx context.Context, id string, after int64, take func(client.Event) error) error {
	for next := 0; ; {
		done, err := c.call(id)
		if err != nil {
			return err
		}
		more, open := c.log[next:], c.open
		next = len(c.log)
		done()
		for _, e := range more {
			if e.Kind == "record" && e.Seq <= after {
				continue
			}
			if err := take(e); err != nil {
				return err
			}
			if c.broken() {
				return errors.New("the connection broke")
			}
		}
		if !open {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func (c *core) broken() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cut == 0 {
		return false
	}
	c.cut--
	return c.cut == 0
}

func (c *core) set(change func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change()
}

func (c *core) got() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.files
}

func openCarrier(t *testing.T) (*cluster, string) {
	t.Helper()
	c := openCluster(t)
	c.core = &core{parts: map[string][]byte{}}
	c.now.Close()
	c.start()
	me := c.person()
	c.confirm()
	return c, me
}

func packed(t *testing.T, files ...string) []byte {
	t.Helper()
	var b bytes.Buffer
	zip := gzip.NewWriter(&b)
	w := tar.NewWriter(zip)
	for i := 0; i < len(files); i += 2 {
		h := &tar.Header{Name: files[i], Mode: 0o644, Size: int64(len(files[i+1])), Typeflag: tar.TypeReg}
		if strings.HasSuffix(files[i], "@") {
			h = &tar.Header{Name: strings.TrimSuffix(files[i], "@"), Linkname: files[i+1], Typeflag: tar.TypeSymlink}
		}
		require.NoError(t, w.WriteHeader(h))
		if h.Typeflag == tar.TypeReg {
			_, _ = io.WriteString(w, files[i+1])
		}
	}
	require.NoError(t, errors.Join(w.Close(), zip.Close()))
	return b.Bytes()
}

// bytesOf fetches a part of the result as its owner does.
func (c *cluster) bytesOf(me, run, part string) string {
	c.t.Helper()
	r, err := http.NewRequestWithContext(c.t.Context(), "GET", c.url+runs+"/"+run+"/result/"+part, nil)
	require.NoError(c.t, err)
	r.Header.Set("Authorization", "Bearer "+me)
	res, err := http.DefaultClient.Do(r)
	require.NoError(c.t, err)
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	require.NoError(c.t, err)
	require.Equal(c.t, 200, res.StatusCode, string(b))
	return string(b)
}

// A folder comes in two pieces and reaches the base as one archive with the digest that the run names. The controller dies while the run
// waits for the folder, and again while it brings the result.
func TestController_AFolderAndItsResult(t *testing.T) {
	c, me := openCarrier(t)
	folder := strings.Repeat("a folder ", 1000)
	sum := sha256.Sum256([]byte(folder))
	id := c.ask(me, 1, fmt.Sprintf(`{"kind":"command","image":"standard","command":["true"],"limits":{"time_seconds":86400},"outputs":["report.json","b/c.txt","link","gone"],`+
		`"inputs":{"workspace":{"bytes":%d,"sha256":"%s"}}}`, len(folder), hex.EncodeToString(sum[:])))[0]
	for _, at := range []int{0, 4000} {
		end := min(at+5000, len(folder))
		if at == 0 {
			end = 4000
		}
		status, out := c.call(me, "PUT", fmt.Sprintf("%s/%s/inputs/workspace?position=%d", runs, id, at), "", folder[at:end])
		require.Equal(t, 200, status, out)
	}
	c.until("the run is made", func() bool { return c.base(id) != nil })
	spec := c.base(id)["spec"].(fields)
	require.Equal(t, fields{"changes": true, "outputs": []any{"/workspace/report.json", "/workspace/b/c.txt", "/workspace/link", "/workspace/gone"}}, spec["results"])
	c.says(id, fields{"state": "preparing"})
	c.turn()
	require.Nil(t, c.core.got(), "the base does not wait yet")

	c.now.Close()
	c.start()
	c.core.set(func() { c.core.unknown, c.core.fail = 2, 2 })
	c.says(id, fields{"state": "waiting"})
	c.until("the base has the folder", func() bool { return c.core.got() != nil })
	got := c.core.got()
	digest := sha512.Sum384(got)
	require.Equal(t, fields{"kind": "archive", "bytes": float64(len(got)), "digest": "sha384:" + hex.EncodeToString(digest[:])}, spec["inputs"].(fields)["files"])
	zip, err := gzip.NewReader(bytes.NewReader(got))
	require.NoError(t, err)
	plain, err := io.ReadAll(zip)
	require.NoError(t, err)
	require.Equal(t, folder, string(plain))

	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
	c.core.set(func() {
		c.core.parts["patch"] = []byte("diff --git")
		c.core.parts["changes"] = []byte("nobody asks for this")
		c.core.parts["outputs"] = packed(t, "workspace/report.json", "{}", "workspace/other", "no", "workspace/b/c.txt", "", "workspace/link@", "/etc/passwd")
		c.core.fail = 1000
	})
	o := c.base(id)["status"].(fields)
	o["state"], o["end"] = "completed", fields{"reason": "exited", "exitStatus": 0}
	c.says(id, o)
	for range 5 {
		c.turn()
	}
	state, _ := c.state(id)
	require.Equal(t, "running", state, "no end before the result is safe")
	c.now.Close()
	c.start()
	c.core.set(func() { c.core.fail = 1 })
	c.files.Refuse(1)
	c.until("the end", c.in(id, "completed"))
	require.Equal(t, "diff --git", c.bytesOf(me, id, "patch"))
	require.Equal(t, "{}", c.bytesOf(me, id, "report.json"))
	_, out := c.call(me, "GET", runs+"/"+id+"/result", "", "")
	require.Len(t, out["outputs"], 2, "a link is no file, and the last one was not made")
}

func TestController_AResultThatIsNotThere(t *testing.T) {
	c, me := openCarrier(t)
	id := c.ask(me, 1, long)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	// It was over before the base saw it run.
	c.says(id, fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}})
	c.until("the end", c.in(id, "failed"))
	_, cause := c.state(id)
	require.Equal(t, "The command ended with the status 0. Its result could not be kept.", cause)
}

// A run that is stopped keeps what it did until then.
func TestController_AStopKeepsTheResult(t *testing.T) {
	c, me := openCarrier(t)
	c.core.parts["patch"] = []byte("half")
	id := c.ask(me, 1, long)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	c.says(id, fields{"state": "running"})
	c.until("it runs", c.in(id, "running"))
	status, out := c.call(me, "POST", runs+"/"+id+"/stop", "", "")
	require.Less(t, status, 300, out)
	c.until("the base is asked", func() bool { c.core.mu.Lock(); defer c.core.mu.Unlock(); return c.core.stopped > 0 })
	require.NotNil(t, c.base(id), "the object stays, and the result with it")
	o := c.base(id)["status"].(fields)
	o["state"], o["end"] = "interrupted", fields{"reason": "stopped"}
	c.says(id, o)
	c.until("the end", c.in(id, "interrupted"))
	require.Equal(t, "half", c.bytesOf(me, id, "patch"))
	require.Equal(t, 1, c.core.stopped)
}

// A run that is followed holds a connection. The runs of one owner do not wait for each other's.
func TestController_AStopOfManyRuns(t *testing.T) {
	c, me := openCarrier(t)
	c.core.parts["patch"], c.core.open = []byte("patch"), true
	ids := c.ask(me, 2, long)
	for _, id := range ids {
		c.until("the run is made", func() bool { return c.base(id) != nil })
		c.says(id, fields{"state": "running"})
	}
	seen := func(n *int, want int) func() bool {
		return func() (ok bool) { c.core.set(func() { ok = *n == want }); return ok }
	}
	c.until("all are followed", seen(&c.core.follows, 2))
	for _, id := range ids {
		status, out := c.call(me, "POST", runs+"/"+id+"/stop", "", "")
		require.Less(t, status, 300, out)
	}
	c.until("the base is asked for each", seen(&c.core.stopped, 2))
	c.core.set(func() { c.core.open = false })
	for _, id := range ids {
		o := c.base(id)["status"].(fields)
		o["state"], o["end"] = "interrupted", fields{"reason": "stopped"}
		c.says(id, o)
		c.until("the end", c.in(id, "interrupted"))
	}
	c.until("no session stays", seen(&c.core.closed, 2))
}

func TestController_AFolderWithAnotherDigest(t *testing.T) {
	c, me := openCarrier(t)
	id := c.ask(me, 1, fmt.Sprintf(`{"kind":"command","image":"standard","command":["true"],"inputs":{"workspace":{"bytes":2,"sha256":"%x"}}}`, sha256.Sum256([]byte("ab"))))[0]
	_, _ = c.call(me, "PUT", runs+"/"+id+"/inputs/workspace?position=0", "", "ab")
	for _, k := range c.files.Keys() {
		require.NoError(t, c.files.Put(t.Context(), k, strings.NewReader("xy"), 2))
	}
	c.until("the end", c.in(id, "failed"))
	_, cause := c.state(id)
	require.Equal(t, "The folder of the run does not have the digest that was declared.", cause)
	require.Nil(t, c.base(id))
}

var _ ctl.Base = (*line)(nil)
