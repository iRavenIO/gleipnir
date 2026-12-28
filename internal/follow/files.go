package follow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	cleanEvery = time.Hour
	cleanAt    = 100
)

var (
	errFiles   = errors.New("the object store does not answer")
	errFetch   = errors.New("the folder could not be fetched")
	errOutputs = errors.New("the named outputs are larger than the limit")
	errOutput  = errors.New("a named output of a run of a set is larger than the limit")
	errDigest  = errors.New("the bytes of the folder do not have the digest that was declared")
)

// await waits until every declared input is there and this copy has a slot. Until then the run takes no slot, so that
// callers who send nothing hold up nobody. It gives false when the run has ended instead.
func (t *trip) await(ctx context.Context) bool {
	f := t.f
	if t.move(ctx, domain.Waiting, "") != nil {
		return false
	}
	f.count(func() { f.busy--; f.waiting++; t.slot = false })
	defer f.count(func() { f.waiting-- })
	declared := t.run.Inputs.Workspace.Bytes
	var have int64
	began, last := time.Now(), time.Now()
	tick := time.NewTicker(f.Every)
	defer tick.Stop()
	for have < declared {
		parts, err := f.Store.Parts(ctx, t.run.ID, domain.Workspace)
		if err == nil {
			if n := received(parts); n > have {
				have, last = n, time.Now()
				continue
			}
			if time.Since(last) > f.Patience || time.Since(began) > f.InputsIn {
				_ = t.finish(ctx, domain.Failed, domain.NotArrived(have, declared))
				return false
			}
		}
		if !t.pause(ctx, tick) {
			return false
		}
	}
	f.count(func() { f.ready++ })
	defer f.count(func() { f.ready-- })
	for !t.takeSlot() {
		if !t.pause(ctx, tick) {
			return false
		}
	}
	return true
}

func received(parts []domain.InputPart) (n int64) {
	for _, p := range parts {
		n += p.Bytes
	}
	return n
}

func (t *trip) pause(ctx context.Context, tick *time.Ticker) bool {
	select {
	case <-tick.C:
		return true
	case <-ctx.Done():
		_ = t.finish(ctx, domain.Interrupted, t.sentence(context.Cause(ctx)))
		return false
	}
}

func (f *Follower) count(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (t *trip) takeSlot() bool {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	if t.f.busy >= t.f.AtOnce {
		return false
	}
	t.f.busy++
	t.slot = true
	return true
}

// workspace reads the parts of the archive one after another. Its last answer is an error if the digest is another one.
func (t *trip) workspace(ctx context.Context) (io.ReadCloser, error) {
	parts, err := t.f.Store.Parts(ctx, t.run.ID, domain.Workspace)
	if err != nil {
		return nil, errFetch
	}
	return &joined{ctx: ctx, files: t.f.Files, parts: parts, sum: sha256.New(), want: t.run.Inputs.Workspace.SHA256}, nil
}

type joined struct {
	ctx   context.Context
	files files.Store
	parts []domain.InputPart
	now   io.ReadCloser
	left  int64
	sum   hash.Hash
	want  string
}

func (j *joined) Read(p []byte) (int, error) {
	for j.left == 0 {
		_ = j.Close()
		if len(j.parts) == 0 {
			if hex.EncodeToString(j.sum.Sum(nil)) != j.want {
				return 0, errDigest
			}
			return 0, io.EOF
		}
		r, err := j.files.Get(j.ctx, j.parts[0].Object)
		if err != nil {
			return 0, errFetch
		}
		j.now, j.left, j.parts = r, j.parts[0].Bytes, j.parts[1:]
	}
	n, err := j.now.Read(p[:min(int64(len(p)), j.left)])
	j.left -= int64(n)
	_, _ = j.sum.Write(p[:n])
	if err != nil && j.left > 0 {
		return n, errFetch
	}
	return n, nil
}

func (j *joined) Close() error {
	if j.now != nil {
		_ = j.now.Close()
		j.now = nil
	}
	return nil
}

// append writes events, the bytes of blocks first. A repeat writes the same again.
func (t *trip) append(ctx context.Context, events []domain.Event) error {
	for _, e := range events {
		if !e.InStore {
			continue
		}
		if err := t.put(ctx, files.Output(files.OfRun(t.run), e.Position), bytes.NewReader(e.Data), int64(len(e.Data))); err != nil {
			return errFiles
		}
	}
	return t.f.Store.Append(ctx, t.run.ID, t.f.ID, events)
}

func (t *trip) put(ctx context.Context, key string, r io.Reader, size int64) error {
	err := t.f.Files.Put(ctx, key, r, size)
	if err != nil {
		logx.Event(ctx, "follow.not_kept", logx.ErrorKind("object_store"))
	}
	return err
}

// leaveOut makes gaps of the blocks among events.
func leaveOut(events []domain.Event) {
	for i, e := range events {
		if e.InStore {
			events[i] = domain.Event{Position: e.Position, At: e.At, Type: domain.EventGap, Bytes: int64(len(e.Data))}
		}
	}
}

// collect keeps the result of a command that ended, whatever ended it. A copy that must let go of its runs has no time
// for that.
func (t *trip) collect(work place.Work, why error) error {
	if errors.Is(why, errDown) || errors.Is(why, errGone) {
		return nil
	}
	ctx, cancel := context.WithTimeout(t.here, t.f.ResultIn)
	defer cancel()
	var parts []domain.ResultPart
	left := int64(domain.MostOutputs)
	var tooLarge error
	err := work.Collect(ctx, t.run.Outputs, func(name string, size int64, r io.ReadSeeker) error {
		if name != domain.PatchPart {
			if t.run.Set != "" && size > domain.MostSetOutput {
				tooLarge = errOutput // the others are kept
				return nil
			}
			if left -= size; left < 0 {
				return errOutputs
			}
		}
		sum := sha512.New384()
		n, err := io.Copy(sum, during{ctx, r})
		if err != nil {
			return err
		}
		if n != size {
			return errors.New("follow: a part of the result has another length than it says")
		}
		p := domain.ResultPart{Number: len(parts), Name: name, Bytes: size, SHA384: hex.EncodeToString(sum.Sum(nil))}
		if size > 0 {
			if err := t.offer(ctx, files.Result(files.OfRun(t.run), p.Number), r, size); err != nil {
				return err
			}
		}
		parts = append(parts, p)
		return nil
	})
	if err != nil {
		logx.Event(ctx, "follow.not_collected", logx.ErrorKind("result"))
		if !errors.Is(err, errOutputs) {
			return err
		}
	}
	// What came before the outputs were too large together is kept.
	return errors.Join(err, tooLarge, t.write(ctx, func(ctx context.Context) error { return t.f.Store.KeepResult(ctx, t.run.ID, t.f.ID, parts) }))
}

// offer puts an object until the store takes it or ctx ends.
func (t *trip) offer(ctx context.Context, key string, r io.ReadSeeker, size int64) error {
	for {
		if _, err := r.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if t.put(ctx, key, r, size) == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errFiles
		case <-time.After(tryAgain):
		}
	}
}

// during ends the reads of r with ctx.
type during struct {
	ctx context.Context
	r   io.Reader
}

func (d during) Read(p []byte) (int, error) {
	if err := d.ctx.Err(); err != nil {
		return 0, err
	}
	return d.r.Read(p)
}

// clean removes the files of runs and sets that ended long ago, until ctx ends. Copies that do so at once do no harm.
func (f *Follower) clean(ctx context.Context) {
	t := time.NewTicker(cleanEvery)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := f.cleanOnce(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "follow.clean_failed", logx.ErrorKind("store"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

func (f *Follower) cleanOnce(ctx context.Context) error {
	for {
		old, err := f.Store.WithOldFiles(ctx, cleanAt)
		if err != nil || len(old) == 0 {
			return err
		}
		for _, id := range old {
			if err := f.Store.ForgetFiles(ctx, id); err != nil {
				return err
			}
			if err := files.RemoveAll(ctx, f.Files, files.Of(id)); err != nil {
				return err
			}
			if err := f.Store.FilesRemoved(ctx, id); err != nil {
				return err
			}
		}
	}
}
