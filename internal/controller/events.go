package controller

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/output"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	// tellEvery is the time between two batches. Each has the output of all runs of this controller.
	tellEvery = time.Second
	// batchBytes is how much output goes into one batch.
	batchBytes = 4 << 20
	// runWaits and allWait are how much output of a run, and of all runs, waits here for the installation. What is more stays in the base,
	// which keeps the last part of it.
	runWaits = 8 << 20
	allWait  = 64 << 20
	// window is how much the base may send ahead.
	window = 1 << 20
	// attachSoon is the time between two tries after a connection that brought something, and while a program may begin at any moment: the
	// base shows nothing of a program that is over.
	attachSoon = 250 * time.Millisecond
	attachLate = 2 * time.Second

	lostOutput = " The last part of its output could not be kept."
)

// Program is a connection with the output of a program of the base.
type Program interface {
	Read() (client.Frame, error)
	// Allow lets the base send a stream up to a position.
	Allow(stream int, to uint64) error
	Close()
}

var streams = []string{output.Out, output.Err}

// saying is the output of one run on its way from the base to the installation.
type saying struct {
	run, number string
	buffer      output.Buffer
	// at is how far each stream was read. Only the reader has it.
	at [2]int64
	// moved is told after each batch.
	moved chan struct{}

	mu sync.Mutex
	// waiting is cut already and may have been sent. Kept events stand before it, for upto bytes of each stream.
	waiting []domain.Event
	kept    int64
	upto    [2]int64
	objects int
	last    time.Time
	// closed says that no more output comes, and gone that the installation wants none.
	closed, gone bool
}

// Output follows the output of a run. over says that the run of the base has ended. It is done when the installation has all.
func (f *Files) Output(a Assignment, uid, id string, over bool) (lost string, done bool) {
	done, err := f.do(a.Spec.Run, "output", resultWithin, false, func(ctx context.Context, c *carried) error {
		return f.say(ctx, c, a, uid, id)
	})
	f.mu.Lock()
	f.runs[a.Spec.Run].over = over
	f.mu.Unlock()
	if done && err != nil {
		lost = lostOutput
	}
	return lost, done
}

func (f *Files) ended(c *carried) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return c.over
}

func (f *Files) say(ctx context.Context, c *carried, a Assignment, uid, id string) error {
	f.mu.Lock()
	s := c.saying
	f.mu.Unlock()
	if s == nil {
		had, err := f.API.events(ctx, []toldRun{{Run: a.Spec.Run, Number: a.Spec.Number}})
		if err != nil {
			return err
		}
		if had[0].Over {
			return nil
		}
		// An earlier process may have brought a part. The base gives the rest, if it still has it.
		s = &saying{run: a.Spec.Run, number: a.Spec.Number, moved: make(chan struct{}, 1), kept: had[0].Kept, upto: [2]int64{had[0].Stdout, had[0].Stderr}}
		s.buffer.Now = func() int64 { return time.Now().UnixMilli() }
		s.buffer.Resume(s.kept, s.upto)
		s.at = s.upto
		f.mu.Lock()
		c.saying = s
		f.mu.Unlock()
	}
	lost, err := f.read(ctx, c, s, a, uid, id)
	if err != nil {
		return err
	}
	s.buffer.Close()
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	for !s.empty() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.moved:
		}
	}
	return lost
}

// read gives all output of the program to the buffer. lost is an error that stays: nobody can tell how much is missing.
func (f *Files) read(ctx context.Context, c *carried, s *saying, a Assignment, uid, id string) (lost, err error) {
	for begun := time.Now(); ; {
		was := s.at
		err := f.attach(ctx, c, s, a, uid, id)
		var said *client.Error
		switch {
		case err == nil:
			return nil, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case errors.As(err, &said) && said.Code == "wrong_state" && f.ended(c):
			// The base shows no output any more. The log of the run says how much there was.
			return f.missing(ctx, c, s, a, uid, id)
		case f.ended(c):
			return nil, err
		}
		pause := attachSoon
		if s.at == was && (s.at != [2]int64{} || time.Since(begun) > time.Minute) || said != nil && (said.Code == "wrong_state" || said.Code == "rate_limited" || said.Code == "limit_reached") {
			pause = attachLate
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
		}
	}
}

// attach reads over one connection. Nil: the program is over and the buffer has all of it.
func (f *Files) attach(ctx context.Context, c *carried, s *saying, a Assignment, uid, id string) error {
	var p Program
	if err := f.open(ctx, c, a, uid, func(b Base) (err error) {
		p, err = b.Program(ctx, id, uint64(s.at[0]), uint64(s.at[1])) //nolint:gosec // counts
		return err
	}); err != nil {
		return err
	}
	defer p.Close()
	var allowed [2]int64
	allow := func(i int) error {
		if s.at[i]+window/2 <= allowed[i] {
			return nil
		}
		if err := f.room(ctx, s); err != nil {
			return err
		}
		allowed[i] = s.at[i] + window
		return p.Allow(i+1, uint64(allowed[i])) //nolint:gosec // counts
	}
	if err := errors.Join(allow(0), allow(1)); err != nil {
		return fromBase{err}
	}
	for {
		frame, err := p.Read()
		if err != nil {
			return fromBase{err}
		}
		i := frame.Stream - 1
		switch frame.Kind {
		case "gap":
			s.skip(i, int64(frame.To)) //nolint:gosec // a count
		case "output":
			s.skip(i, int64(frame.At))         //nolint:gosec // a count
			had := s.at[i] - int64(frame.At)   //nolint:gosec // a count
			if had >= int64(len(frame.Data)) { // it came before
				continue
			}
			s.buffer.Write(streams[i], frame.Data[had:])
			s.at[i] += int64(len(frame.Data)) - had
		case "exit":
			return nil
		case "error":
			return fromBase{frame.Error}
		default:
			continue
		}
		if err := allow(i); err != nil {
			return fromBase{err}
		}
	}
}

// skip puts a gap where bytes up to a position are missing.
func (s *saying) skip(stream int, to int64) {
	if n := to - s.at[stream]; n > 0 {
		s.buffer.Gap(streams[stream], n)
		s.at[stream] = to
	}
}

// missing puts gaps for what the program wrote and nobody has.
func (f *Files) missing(ctx context.Context, c *carried, s *saying, a Assignment, uid, id string) (lost, err error) {
	var wrote [2]int64
	known := false
	if err := f.open(ctx, c, a, uid, func(b Base) (err error) { wrote, known, err = b.Wrote(ctx, id); return err }); err != nil {
		return nil, err
	}
	if !known {
		return final("output"), nil
	}
	s.skip(0, wrote[0])
	s.skip(1, wrote[1])
	return nil, nil
}

// room waits until output may wait here.
func (f *Files) room(ctx context.Context, s *saying) error {
	for {
		own := s.size()
		if own == 0 || own < runWaits && f.waiting.Load() < allWait {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.moved:
		case <-time.After(tellEvery):
		}
	}
}

func (s *saying) size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes()
}

func (s *saying) bytes() (n int64) {
	for _, e := range s.waiting {
		n += int64(len(e.Data))
	}
	return n + s.buffer.Size()
}

func (s *saying) empty() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gone || len(s.waiting) == 0 && s.closed && s.buffer.Empty()
}

// next gives what goes into the next batch, and whether more waits.
func (s *saying) next() (toldRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := toldRun{Run: s.run, Number: s.number, After: s.kept, Stdout: s.upto[0], Stderr: s.upto[1]}
	if s.gone || !s.closed && time.Since(s.last) < output.Spread(s.objects) && s.bytes() < output.ObjectBytes {
		return out, false
	}
	s.waiting = append(s.waiting, s.buffer.Take(s.closed)...)
	part := output.OneObject(s.waiting)
	for _, e := range part {
		out.Events = append(out.Events, toldEvent{At: e.At, Type: e.Type, Stream: e.Stream, Data: e.Data, Bytes: e.Bytes, Block: e.Block})
	}
	return out, len(part) < len(s.waiting)
}

func (s *saying) took(sent toldRun, has keptRun) {
	s.mu.Lock()
	if s.gone = s.gone || has.Over; s.gone {
		s.waiting = nil
		s.buffer.Take(true)
	} else {
		for _, e := range s.waiting[:len(sent.Events)] {
			s.upto = output.Upto(s.upto, e)
		}
		s.waiting, s.kept = slices.Clone(s.waiting[len(sent.Events):]), s.kept+int64(len(sent.Events))
		s.objects, s.last = s.objects+1, time.Now()
	}
	s.mu.Unlock()
	select {
	case s.moved <- struct{}{}:
	default:
	}
}

// tell sends batches until ctx ends. What the installation did not take goes once more.
func (f *Files) tell(ctx context.Context) {
	tick := time.NewTicker(f.tellEvery())
	defer tick.Stop()
	for {
		more, err := f.batch(ctx)
		if err != nil && ctx.Err() == nil {
			logx.Event(ctx, "controller.output_waits", logx.ErrorKind("files_installation"))
		}
		if more && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (f *Files) tellEvery() time.Duration { return min(f.Pause, tellEvery) }

// batch sends one batch, and says whether more waits.
func (f *Files) batch(ctx context.Context) (more bool, err error) {
	f.mu.Lock()
	var all []*saying
	for _, c := range f.runs {
		if c.saying != nil {
			all = append(all, c.saying)
		}
	}
	f.mu.Unlock()
	var from []*saying
	var runs []toldRun
	size, waiting := 0, int64(0)
	for _, s := range all {
		waiting += s.size()
		if size >= batchBytes || len(runs) == mostRuns {
			more = true
			continue
		}
		part, rest := s.next()
		more = more || rest
		if len(part.Events) == 0 {
			continue
		}
		for _, e := range part.Events {
			size += len(e.Data)
		}
		from, runs = append(from, s), append(runs, part)
	}
	f.waiting.Store(waiting)
	if len(runs) == 0 {
		return false, nil
	}
	has, err := f.API.events(ctx, runs)
	if err != nil {
		return false, err
	}
	for i, s := range from {
		s.took(runs[i], has[i])
	}
	return more, nil
}

// ofProgram tells whether a record is of the program of a run. The base writes the first one before it starts the program.
func ofProgram(text []byte) bool {
	var said struct {
		Kind  string `json:"kind"`
		Attrs struct {
			ID  string `json:"id"`
			Act string `json:"act"`
		} `json:"attrs"`
	}
	return json.Unmarshal(text, &said) == nil && said.Kind == "process" && said.Attrs.ID == "main" && said.Attrs.Act == "exec"
}

// Began tells whether the program of a run that ended was ever started. It is not known when the base cannot give its log.
func (f *Files) Began(a Assignment, uid, id string) (began, known, done bool) {
	done, err := f.do(a.Spec.Run, "began", resultWithin, false, func(ctx context.Context, c *carried) error {
		var found bool
		if err := f.open(ctx, c, a, uid, func(b Base) (err error) { found, err = b.Began(ctx, id); return err }); err != nil {
			return err
		}
		f.mu.Lock()
		c.began = found
		f.mu.Unlock()
		return nil
	})
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runs[a.Spec.Run].began, err == nil, done
}

// wrote finds in a record how much the program of a run wrote.
func wrote(text []byte) (out [2]int64, found bool) {
	var said struct {
		Kind  string `json:"kind"`
		Attrs struct {
			ID     string `json:"id"`
			Act    string `json:"act"`
			Step   string `json:"step"`
			Stdout *int64 `json:"stdoutBytes"`
			Stderr *int64 `json:"stderrBytes"`
		} `json:"attrs"`
	}
	if json.Unmarshal(text, &said) != nil {
		return out, false
	}
	a := said.Attrs
	if said.Kind != "process" || a.ID != "main" || a.Act != "exec" || a.Step != "closed" || a.Stdout == nil || a.Stderr == nil {
		return out, false
	}
	return [2]int64{*a.Stdout, *a.Stderr}, true
}
