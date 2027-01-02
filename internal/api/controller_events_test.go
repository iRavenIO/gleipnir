package api

import (
	"context"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/client"
	ctl "github.com/iRavenIO/gleipnir/internal/controller"
)

// program is the program of a run in the base. The lock of the core guards it.
type writer struct {
	wrote [2]string
	// from is the oldest byte of each stream that the base still has.
	from [2]int
	// over says that it ended, gone that the base shows nothing of it any more, and silent that its log does not say how much it wrote.
	over, gone, silent bool
	// breaks is how many frames a connection lives.
	breaks int
}

type connection struct {
	c      *core
	at     [2]int
	allow  [2]int
	frames int
	closed chan struct{}
}

func (c *core) Program(_ context.Context, id string, stdout, stderr uint64) (ctl.Program, error) {
	done, err := c.call(id)
	if err != nil {
		return nil, err
	}
	defer done()
	if c.program != nil && c.program.gone {
		return nil, &client.Error{Code: "wrong_state"}
	}
	return &connection{c: c, at: [2]int{int(stdout), int(stderr)}, closed: make(chan struct{})}, nil
}

func (c *core) Wrote(_ context.Context, id string) (out [2]int64, known bool, err error) {
	done, err := c.call(id)
	if err != nil {
		return out, false, err
	}
	defer done()
	p := c.program
	return [2]int64{int64(len(p.wrote[0])), int64(len(p.wrote[1]))}, !p.silent, nil
}

func (c *core) Began(_ context.Context, id string) (bool, error) {
	done, err := c.call(id)
	if err != nil {
		return false, err
	}
	defer done()
	return c.program != nil, nil
}

func (n *connection) Allow(stream int, to uint64) error { n.allow[stream-1] = int(to); return nil }

func (n *connection) Close() { close(n.closed) }

func (n *connection) Read() (client.Frame, error) {
	for {
		if f, err := n.next(); f.Kind != "" || err != nil {
			return f, err
		}
		select {
		case <-n.closed:
			return client.Frame{}, errors.New("closed")
		case <-time.After(time.Millisecond):
		}
	}
}

func (n *connection) next() (client.Frame, error) {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	p := n.c.program
	if p == nil {
		return client.Frame{Kind: "exit"}, nil
	}
	if n.frames++; p.breaks > 0 && n.frames > p.breaks || p.gone {
		return client.Frame{}, errors.New("broken off")
	}
	whole := true
	for i, text := range p.wrote {
		at := n.at[i]
		if p.from[i] > at {
			n.at[i] = p.from[i]
			return client.Frame{Kind: "gap", Stream: i + 1, At: uint64(at), To: uint64(p.from[i])}, nil
		}
		if to := min(len(text), at+40_000, n.allow[i]); to > at {
			n.at[i] = to
			return client.Frame{Kind: "output", Stream: i + 1, At: uint64(at), Data: []byte(text[at:to])}, nil
		}
		whole = whole && at == len(text)
	}
	if p.over && whole {
		return client.Frame{Kind: "exit"}, nil
	}
	n.frames--
	return client.Frame{}, nil
}

// output joins the output of a run as its owner sees it. Every gap stands there with its size, and the positions have no hole.
func (c *cluster) output(who, id string) (out [2]string, gaps []int64) {
	c.t.Helper()
	after := int64(0)
	for {
		status, got := c.call(who, "GET", runs+"/"+id+"/events?limit=100&after="+strconv.FormatInt(after, 10), "", "")
		require.Equal(c.t, 200, status, got)
		all := got["events"].([]any)
		if len(all) == 0 {
			return out, gaps
		}
		for _, one := range all {
			e := one.(fields)
			after++
			require.EqualValues(c.t, after, e["position"])
			switch e["type"] {
			case "output":
				out[map[string]int{"stdout": 0, "stderr": 1}[e["stream"].(string)]] += decoded(c.t, e["data"].(string))
			case "gap":
				gaps = append(gaps, int64(e["bytes"].(float64)))
			}
		}
	}
}

func decoded(t *testing.T, text string) string {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(text)
	require.NoError(t, err)
	return string(b)
}

// running gives a run that the base made and that runs.
func (c *cluster) running(me string, p *writer) string {
	c.t.Helper()
	c.core.set(func() { c.core.parts["patch"], c.core.program = []byte("patch"), p })
	id := c.ask(me, 1, long)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	c.says(id, fields{"state": "running"})
	return id
}

func (c *cluster) write(stream int, text string) {
	c.core.set(func() { c.core.program.wrote[stream] += text })
}

func exited() fields {
	return fields{"state": "completed", "end": fields{"reason": "exited", "exitStatus": 0}}
}

// The program writes while the connection breaks often, while the installation is away, and while the controller dies.
func TestController_OutputArrivesOnce(t *testing.T) {
	c, me := openCarrier(t)
	id := c.running(me, &writer{breaks: 3})
	var want [2]string
	write := func(stream int, text string) { want[stream] += text; c.write(stream, text) }
	shows := func() bool { got, gaps := c.output(me, id); return got == want && gaps == nil }
	write(0, "begin\n")
	write(1, "error\n")
	c.until("the first output is there", shows)

	c.server.Down(true)
	write(0, strings.Repeat("0123456789", 20_000))
	for range 2 {
		_ = c.now.Turn(t.Context())
		time.Sleep(time.Millisecond)
	}
	c.server.Down(false)
	write(1, strings.Repeat("abcdefghij", 20_000))
	c.until("what was written meanwhile is there", shows)

	c.server.Down(true)
	write(0, "while it was away\n")
	time.Sleep(20 * time.Millisecond)
	c.now.Close()
	c.server.Down(false)
	c.start()
	write(1, "last\n")
	c.core.set(func() { c.core.program.over = true })
	c.says(id, exited())
	c.until("the end", c.in(id, "completed"))
	require.True(t, shows())
	states := c.states(id)
	require.Equal(t, []string{"queued", "preparing", "starting", "running", "ending", "completed"}, states)
}

// A program that was over before anybody saw it run.
func TestController_TheOutputOfAQuickRun(t *testing.T) {
	c, me := openCarrier(t)
	c.core.set(func() {
		c.core.parts["patch"], c.core.program = []byte("patch"), &writer{wrote: [2]string{"hi\n", ""}, over: true}
	})
	id := c.ask(me, 1, long)[0]
	c.until("the run is made", func() bool { return c.base(id) != nil })
	c.says(id, exited())
	c.until("the end", c.in(id, "completed"))
	got, gaps := c.output(me, id)
	require.Equal(t, [2]string{"hi\n", ""}, got)
	require.Empty(t, gaps)
}

func TestController_OutputThatIsLost(t *testing.T) {
	c, me := openCarrier(t)
	id := c.running(me, &writer{wrote: [2]string{"0123456789", "abc"}})
	c.until("the first output is there", func() bool { got, _ := c.output(me, id); return got == [2]string{"0123456789", "abc"} })
	c.now.Close()
	c.core.stop()
	c.core.set(func() { c.core.program.wrote[0] += "lostkept"; c.core.program.from[0] = 14 })
	c.start()
	c.until("the rest is there", func() bool { got, _ := c.output(me, id); return got[0] == "0123456789kept" })

	// The run ends while no controller is there.
	c.now.Close()
	c.core.stop()
	c.core.set(func() { c.core.program.wrote[1] += "nobody"; c.core.program.gone = true })
	c.says(id, exited())
	c.start()
	c.until("the end", c.in(id, "completed"))
	got, gaps := c.output(me, id)
	require.Equal(t, [2]string{"0123456789kept", "abc"}, got)
	require.Equal(t, []int64{4, 6}, gaps)
	_, cause := c.state(id)
	require.Equal(t, "The command ended with the status 0.", cause)
}

func TestController_ALogThatDoesNotSayHowMuchIsLost(t *testing.T) {
	c, me := openCarrier(t)
	id := c.running(me, &writer{gone: true, silent: true})
	c.until("it runs", c.in(id, "running"))
	c.says(id, exited())
	c.until("the end", c.in(id, "completed"))
	_, cause := c.state(id)
	require.Equal(t, "The command ended with the status 0. The last part of its output could not be kept.", cause)
}

func TestController_ALotOfOutput(t *testing.T) {
	c, me := openCarrier(t)
	text := strings.Repeat("0123456789abcde\n", 5<<16)
	id := c.running(me, &writer{wrote: [2]string{text, "x"}, over: true})
	c.says(id, exited())
	c.until("the end", c.in(id, "completed"))
	got, gaps := c.output(me, id)
	require.True(t, got == [2]string{text, "x"})
	require.Empty(t, gaps)
}

// The base says the same of a program that never started and of one whose machine went away. Only its log tells them apart.
func TestController_AProgramThatNeverStarted(t *testing.T) {
	gone := fields{"state": "failed", "end": fields{"reason": "machine_lost"}, "image": fields{"name": "standard"},
		"failure": fields{"code": "machine_lost", "message": "The machine was lost."}}
	for name, one := range map[string]struct {
		program      *writer
		state, cause string
	}{
		"never": {nil, "failed", "The program never started: the cluster could not pull the image standard, or had no room for the run. " +
			"The cluster ended the run: machine_lost: The machine was lost."},
		"it did": {&writer{wrote: [2]string{"some", ""}, over: true}, "interrupted", "The cluster ended the run: machine_lost: The machine was lost."},
	} {
		t.Run(name, func(t *testing.T) {
			c, me := openCarrier(t)
			c.core.set(func() { c.core.parts["patch"], c.core.program, c.core.fail = []byte("patch"), one.program, 2 })
			id := c.ask(me, 1, long)[0]
			c.until("the run is made", func() bool { return c.base(id) != nil })
			c.says(id, gone)
			c.until("the end", c.in(id, one.state))
			_, cause := c.state(id)
			require.Equal(t, one.cause, cause)
			if one.program != nil {
				got, _ := c.output(me, id)
				require.Equal(t, one.program.wrote, got)
			}
		})
	}
}
