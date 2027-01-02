package controller

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/aviary/go/client"
	"github.com/iRavenIO/gleipnir/internal/controller/owners"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	// baseDir is the folder of the program in the base.
	baseDir = "/workspace"

	// accessMinutes is how long the key of a session opens one run. A new one is made after renewAfter.
	accessMinutes = 15
	renewAfter    = 10 * time.Minute
	// knownWithin is how long the core of the base has to learn of an access.
	knownWithin = 30 * time.Second
	// resultWithin is how long the base may fail to give a result before it counts as lost, and stopWithin how long it may fail to stop a run.
	resultWithin = 10 * time.Minute
	stopWithin   = time.Minute

	pieceBytes = 8 << 20
	// atOnce is how many folders and results are on their way at once.
	atOnce = 4

	lostResult  = " Its result could not be kept."
	lostOutputs = " Its named outputs are larger than the limit together and were not all kept."
)

// Base is what the controller asks of the core of the base, in a session of its own.
type Base interface {
	SendInput(ctx context.Context, id, name string, input client.Input) error
	// SendSecrets seals values to the gateway of a run. The base takes them only before the program begins.
	SendSecrets(ctx context.Context, run client.Run, secrets []client.Secret, values map[string][]byte) error
	Result(ctx context.Context, id string) (client.Result, error)
	FetchPart(ctx context.Context, id string, part client.Part, to string) error
	Stop(ctx context.Context, id string) (client.Run, error)
	// Program attaches to the program of a run, behind so many bytes of its output and of its error output.
	Program(ctx context.Context, id string, stdout, stderr uint64) (Program, error)
	Get(ctx context.Context, id string) (client.Run, error)
	// Events gives the log of a run behind a record, and what comes, until the run ends.
	Events(ctx context.Context, id string, after int64, take func(client.Event) error) error
	// Wrote reads in the log of a run that ended how many bytes its program wrote to each stream, if the log says so.
	Wrote(ctx context.Context, id string) (bytes [2]int64, known bool, err error)
	// Began reads in the log of a run that ended whether its program was ever started.
	Began(ctx context.Context, id string) (bool, error)
	// Close lets go of the connections. Nothing is asked afterwards.
	Close()
}

// Files is the Carrier of a cluster. What it holds is gone with the process: the next one fetches and sends again, and both ends
// take the same bytes twice.
type Files struct {
	Owners *owners.Owners
	// API is for bodies that take longer than other calls.
	API *Installation
	// Base opens a session with the base for a run of the owner of a namespace, and gives the public key of that session.
	Base func(space string) (Base, string, error)
	// Dir has room for the folders and results on their way, and for nothing else.
	Dir string
	// Pause is the time between two tries.
	Pause time.Duration

	life context.Context
	gate chan struct{}
	// waiting is how many bytes of output wait for the installation.
	waiting atomic.Int64
	mu      sync.Mutex
	runs    map[string]*carried
}

// Start empties the folder of what an earlier process left. All work ends with ctx.
func (f *Files) Start(ctx context.Context) error {
	old, err := os.ReadDir(f.Dir)
	if err != nil {
		return errors.New("the folder for files on their way cannot be read")
	}
	for _, o := range old {
		if err := os.RemoveAll(filepath.Join(f.Dir, o.Name())); err != nil {
			return errors.New("the folder for files on their way cannot be emptied")
		}
	}
	f.life, f.gate, f.runs = ctx, make(chan struct{}, atOnce), map[string]*carried{}
	go f.tell(ctx)
	return nil
}

// carried is the work for one run.
type carried struct {
	life   context.Context
	end    context.CancelFunc
	jobs   map[string]*job
	folder BaseFolder
	lost   string
	// began says that the log of the base names the program.
	began  bool
	saying *saying
	// over says that the run of the base has ended.
	over bool
	// base is the session of this run, and key its public key. opened is when the run was opened for the key last.
	mu     sync.Mutex
	base   Base
	key    string
	opened time.Time
}

type job struct {
	running, done bool
	// err is the one that stays, and failing the time since which the base fails.
	err     error
	failing time.Time
}

// fromBase marks a fault of the base. The installation may be away for as long as it likes, and the base not.
type fromBase struct{ error }

func (e fromBase) Unwrap() error { return e.error }

// final marks a fault that no repeat changes. Its text is for the person who asked for the run.
type final string

func (e final) Error() string { return string(e) }

// do begins the work of a name for a run, or tells whether it is done. within is how long the base may fail.
func (f *Files) do(run, name string, within time.Duration, queue bool, work func(ctx context.Context, c *carried) error) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.runs[run]
	if c == nil {
		c = &carried{jobs: map[string]*job{}}
		c.life, c.end = context.WithCancel(f.life)
		f.runs[run] = c
	}
	j := c.jobs[name]
	if j == nil {
		j = &job{}
		c.jobs[name] = j
	}
	if j.done || j.running {
		return j.done, j.err
	}
	j.running = true
	go func() {
		err := f.pass(c.life, queue, func() error { return work(c.life, c) })
		var stays final
		var base fromBase
		f.mu.Lock()
		now := time.Now()
		switch {
		case err == nil:
			j.done = true
		case errors.As(err, &stays):
			j.done, j.err = true, stays
		case !errors.As(err, &base):
			j.failing = time.Time{}
		case j.failing.IsZero():
			j.failing = now
		case now.Sub(j.failing) >= within:
			j.done, j.err = true, err
		}
		again := !j.done
		f.mu.Unlock()
		if again && c.life.Err() == nil {
			kind := logx.Word("files_installation")
			if errors.As(err, &base) {
				kind = "files_base"
			}
			logx.Event(c.life, "controller.files_failed", logx.ErrorKind(kind))
			select {
			case <-c.life.Done():
			case <-time.After(f.Pause):
			}
		}
		f.mu.Lock()
		j.running = false
		f.mu.Unlock()
	}()
	return false, nil
}

func (f *Files) pass(ctx context.Context, queue bool, work func() error) error {
	if queue {
		select {
		case f.gate <- struct{}{}:
			defer func() { <-f.gate }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return work()
}

// Forget ends all work for a run and removes its files.
func (f *Files) Forget(run string) {
	f.mu.Lock()
	c := f.runs[run]
	delete(f.runs, run)
	f.mu.Unlock()
	if c == nil {
		return
	}
	c.end()
	for _, what := range []string{"folder", "patch", "outputs"} {
		_ = os.Remove(f.path(run, what))
	}
}

func (f *Files) path(run, what string) string { return filepath.Join(f.Dir, NameOf(run)+"."+what) }

// Folder fetches the archive and packs it, since the base takes it in gzip only and has to know its digest before the run is made.
func (f *Files) Folder(a Assignment) (*BaseFolder, error) {
	done, err := f.do(a.Spec.Run, "folder", 0, true, func(ctx context.Context, c *carried) error {
		got, err := f.pack(ctx, a)
		if err == nil {
			f.mu.Lock()
			c.folder = got
			f.mu.Unlock()
		}
		return err
	})
	if !done || err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.runs[a.Spec.Run].folder
	return &out, nil
}

type counter int64

func (c *counter) Write(b []byte) (int, error) { *c += counter(len(b)); return len(b), nil }

func (f *Files) pack(ctx context.Context, a Assignment) (out BaseFolder, err error) {
	to, err := os.OpenFile(f.path(a.Spec.Run, "folder"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return out, err
	}
	defer func() { err = errors.Join(err, to.Close()) }()
	var size counter
	packed, plain := sha512.New384(), sha256.New()
	zip, err := gzip.NewWriterLevel(io.MultiWriter(to, packed, &size), gzip.BestSpeed)
	if err != nil {
		return out, err
	}
	position := int64(0)
	for _, n := range a.Spec.Folder.Pieces {
		if err := f.API.folderPiece(ctx, a.Spec.Run, a.Spec.Number, position, n, io.MultiWriter(zip, plain)); err != nil {
			return out, err
		}
		position += n
	}
	if err := zip.Close(); err != nil {
		return out, err
	}
	if hex.EncodeToString(plain.Sum(nil)) != a.Spec.Folder.SHA256 {
		return out, final("The folder of the run does not have the digest that was declared.")
	}
	return BaseFolder{Kind: "archive", Bytes: int64(size), Digest: "sha384:" + hex.EncodeToString(packed.Sum(nil))}, nil
}

// Bring fetches the folder once more if this process does not have it.
func (f *Files) Bring(a Assignment, uid, id string) {
	got, err := f.Folder(a)
	if got == nil || err != nil {
		return
	}
	_, _ = f.do(a.Spec.Run, "bring", bringWithin, true, func(ctx context.Context, c *carried) error {
		from, err := os.Open(f.path(a.Spec.Run, "folder"))
		if err != nil {
			return err
		}
		defer func() { _ = from.Close() }()
		if err := f.open(ctx, c, a, uid, func(b Base) error {
			return b.SendInput(ctx, id, "files", client.Input{Content: from, Bytes: got.Bytes})
		}); err != nil {
			return err
		}
		_ = os.Remove(from.Name())
		return nil
	})
}

func (f *Files) Stop(a Assignment, uid, id string) bool {
	done, err := f.do(a.Spec.Run, "stop", stopWithin, false, func(ctx context.Context, c *carried) error {
		return f.open(ctx, c, a, uid, func(b Base) error {
			_, err := b.Stop(ctx, id)
			return err
		})
	})
	return done && err != nil
}

func (f *Files) Result(a Assignment, uid, id string) (string, bool) {
	done, err := f.do(a.Spec.Run, "result", resultWithin, true, func(ctx context.Context, c *carried) error {
		lost, err := f.result(ctx, c, a, uid, id)
		if code(err) == "not_placed" {
			// Nobody asks for the result of this run any more.
			return nil
		}
		if err == nil {
			f.mu.Lock()
			c.lost = lost
			f.mu.Unlock()
		}
		return err
	})
	if !done {
		return "", false
	}
	if err != nil {
		return lostResult, true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runs[a.Spec.Run].lost, true
}

// open lets the key of the run's session use the run, if it does not yet, and calls the base as the owner. The core learns of a new access a few seconds
// later, and says until then that there is no such run.
func (f *Files) open(ctx context.Context, c *carried, a Assignment, uid string, call func(Base) error) error {
	space := a.Meta.Namespace
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.base == nil {
		base, key, err := f.Base(space)
		if err != nil {
			return fromBase{err}
		}
		c.base, c.key = base, key
		context.AfterFunc(c.life, base.Close)
	}
	if time.Since(c.opened) >= renewAfter {
		mark := rand.Text()[:10]
		err := f.Owners.As(space).CreateKind(ctx, accesses, space, map[string]any{"apiVersion": baseGroup + "/v1alpha1", "kind": "RunAccess",
			"metadata": kube.Meta{Name: a.Meta.Name + "-" + strings.ToLower(mark), Namespace: space},
			"spec": map[string]any{"createdBy": owners.User(space), "run": map[string]string{"name": a.Meta.Name, "uid": uid}, "publicKey": c.key, "role": "use",
				"validMinutes": accessMinutes}}, nil)
		if err != nil {
			return fromBase{err}
		}
		c.opened = time.Now()
	}
	for late := time.Now().Add(knownWithin); ; {
		err := call(c.base)
		var said *client.Error
		if err == nil {
			return nil
		}
		if !errors.As(err, &said) || said.Code != "run_not_found" {
			return fromBase{err}
		}
		if time.Now().After(late) {
			c.opened = time.Time{}
			return fromBase{err}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(f.Pause, time.Second)):
		}
	}
}

// result brings the patch and the named outputs, and says what the base does not have of them.
func (f *Files) result(ctx context.Context, c *carried, a Assignment, uid, id string) (lost string, err error) {
	var has client.Result
	if err := f.open(ctx, c, a, uid, func(b Base) (err error) { has, err = b.Result(ctx, id); return err }); err != nil {
		return "", err
	}
	// fetch gives a part of the base as a file, or nil when the base does not have it.
	fetch := func(name string) (*os.File, int64, error) {
		i := slices.IndexFunc(has.Parts, func(p client.Part) bool { return p.Part == name })
		if i < 0 {
			return nil, 0, nil
		}
		to := f.path(a.Spec.Run, name)
		_ = os.Remove(to) // of an earlier try
		if err := f.open(ctx, c, a, uid, func(b Base) error { return b.FetchPart(ctx, id, has.Parts[i], to) }); err != nil {
			return nil, 0, err
		}
		file, err := os.Open(to)
		return file, has.Parts[i].Bytes, err
	}
	patch, size, err := fetch("patch")
	if err != nil {
		return "", err
	}
	if patch == nil {
		lost = lostResult
	} else {
		err := f.bring(ctx, a, 0, size, patch)
		_, _ = patch.Close(), os.Remove(patch.Name())
		if err != nil {
			return "", err
		}
	}
	if len(a.Spec.Outputs) == 0 {
		return lost, nil
	}
	packed, _, err := fetch("outputs")
	if err != nil {
		return "", err
	}
	if packed == nil {
		return lostResult, nil
	}
	defer func() { _, _ = packed.Close(), os.Remove(packed.Name()) }()
	more, err := f.outputs(ctx, a, packed)
	if lost == "" {
		lost = more
	}
	return lost, err
}

// outputs brings each file of the archive that has the name of an output. A folder or a link is none.
func (f *Files) outputs(ctx context.Context, a Assignment, packed io.Reader) (lost string, err error) {
	zip, err := gzip.NewReader(packed)
	if err != nil {
		return lostResult, nil
	}
	in, left, had := tar.NewReader(zip), int64(domain.MostOutputs), map[int]bool{}
	for {
		h, err := in.Next()
		if errors.Is(err, io.EOF) {
			return lost, nil
		}
		if err != nil {
			return lostResult, nil
		}
		n := slices.IndexFunc(a.Spec.Outputs, func(o string) bool { return h.Name == strings.TrimPrefix(baseDir, "/")+"/"+o }) + 1
		if n == 0 || h.Typeflag != tar.TypeReg || had[n] {
			continue
		}
		if h.Size > left {
			lost = lostOutputs
			continue
		}
		left, had[n] = left-h.Size, true
		if err := f.bring(ctx, a, n, h.Size, in); err != nil {
			return "", err
		}
	}
}

// bring gives one part of the result to the installation.
func (f *Files) bring(ctx context.Context, a Assignment, part int, size int64, from io.Reader) error {
	sum, b := sha512.New384(), make([]byte, min(size, pieceBytes))
	for position := int64(0); position < size; {
		n, err := io.ReadFull(from, b[:min(size-position, pieceBytes)])
		if err != nil {
			return err
		}
		_, _ = sum.Write(b[:n])
		if err := f.API.resultPiece(ctx, a.Spec.Run, a.Spec.Number, part, position, b[:n]); err != nil {
			return err
		}
		position += int64(n)
	}
	return f.API.resultWhole(ctx, a.Spec.Run, a.Spec.Number, part, size, hex.EncodeToString(sum.Sum(nil)))
}
