package follow

import (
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
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	cleanEvery = time.Hour
	cleanAt    = 100
	unmovedAt  = 500
)

var (
	errFiles   = errors.New("the object store does not answer")
	errFetch   = errors.New("the folder could not be fetched")
	errOutputs = errors.New("the named outputs are larger than the limit")
	errOutput  = errors.New("a named output of a run of a set is larger than the limit")
	errShort   = errors.New("the object is shorter than its event says")
	errDigest  = errors.New("the bytes of the folder do not have the digest that was declared")
)

// await waits until every declared input is there and this copy has a slot. Until then the run takes no slot, so that
// callers who send nothing hold up nobody. It gives false when the run has ended instead.
func (t *trip) await(ctx context.Context) bool {
	m := t.m
	if t.move(ctx, domain.Waiting, "") != nil {
		return false
	}
	m.count(func() { m.busy--; m.waiting++; t.slot = false })
	defer m.count(func() { m.waiting-- })
	declared := t.run.Inputs.Workspace.Bytes
	var have int64
	began, last := time.Now(), time.Now()
	tick := time.NewTicker(m.Every)
	defer tick.Stop()
	for have < declared {
		parts, err := m.Store.Parts(ctx, t.run.ID, domain.Workspace)
		if err == nil {
			if n := received(parts); n > have {
				have, last = n, time.Now()
				continue
			}
			if time.Since(last) > m.Patience || time.Since(began) > m.InputsIn {
				_ = t.finish(ctx, domain.Failed, domain.NotArrived(have, declared))
				return false
			}
		}
		if !t.pause(ctx, tick) {
			return false
		}
	}
	m.count(func() { m.ready++ })
	defer m.count(func() { m.ready-- })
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

func (m *Member) count(change func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change()
}

func (t *trip) takeSlot() bool {
	t.m.mu.Lock()
	defer t.m.mu.Unlock()
	if t.m.busy >= t.m.AtOnce {
		return false
	}
	t.m.busy++
	t.slot = true
	return true
}

// workspace reads the parts of the archive one after another. Its last answer is an error if the digest is another one.
func (t *trip) workspace(ctx context.Context) (io.ReadCloser, error) {
	parts, err := t.m.Store.Parts(ctx, t.run.ID, domain.Workspace)
	if err != nil {
		return nil, errFetch
	}
	return &joined{ctx: ctx, files: t.m.Files, parts: parts, sum: sha256.New(), want: t.run.Inputs.Workspace.SHA256}, nil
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

// saying is output on its way into the object store. object is what the last try held, so that a repeat writes the same.
type saying struct {
	t       *trip
	waiting []domain.Event
	object  []domain.Event
	// tried says that the object may be there, though no answer came.
	tried bool
	made  int
	last  time.Time
}

func (s *saying) due() bool { return len(s.waiting) > 0 && time.Since(s.last) >= spread(s.made) }

func bytesOf(events []domain.Event) (n int64) {
	for _, e := range events {
		n += int64(len(e.Data))
	}
	return n
}

// giveUp leaves out what is not kept. An object without an answer may have been read already, so its events keep their
// positions.
func (s *saying) giveUp() {
	if s.tried {
		n := int64(len(s.object))
		s.t.doubt = &domain.Doubt{First: s.t.position + 1, Events: n, Bytes: bytesOf(s.object)}
		s.t.position += n
		s.waiting = s.waiting[n:]
	}
	s.t.leftOut += bytesOf(s.waiting)
}

// next writes one object, if the run is still placed here.
func (s *saying) next(ctx context.Context) error {
	if s.object == nil {
		s.object = oneObject(s.waiting)
		for i := range s.object {
			s.object[i].Position = s.t.position + int64(i) + 1
		}
	}
	if err := s.t.m.Store.Holds(ctx, s.t.on); err != nil {
		return err
	}
	s.tried = true
	if err := files.PutPiece(ctx, s.t.m.Files, files.Pieces(files.OfRun(s.t.run), s.t.on.Number), s.object); err != nil {
		logx.Event(ctx, "follow.not_kept", logx.ErrorKind("object_store"))
		return errFiles
	}
	s.t.position += int64(len(s.object))
	s.waiting, s.object, s.tried = s.waiting[len(s.object):], nil, false
	s.made, s.last = s.made+1, time.Now()
	return nil
}

func (t *trip) put(ctx context.Context, key string, r io.Reader, size int64) error {
	err := t.m.Files.Put(ctx, key, r, size)
	if err != nil {
		logx.Event(ctx, "follow.not_kept", logx.ErrorKind("object_store"))
	}
	return err
}

// collect keeps the result of a command that ended, whatever ended it. A copy that must let go of its runs has no time
// for that.
func (t *trip) collect(work place.Work, why error) error {
	if errors.Is(why, errDown) || errors.Is(why, errGone) {
		return nil
	}
	ctx, cancel := context.WithTimeout(t.here, t.m.ResultIn)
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
	return errors.Join(err, tooLarge, t.write(ctx, func(ctx context.Context) error { return t.m.Store.KeepResult(ctx, t.on, parts) }))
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
func (m *Member) clean(ctx context.Context) {
	t := time.NewTicker(cleanEvery)
	defer t.Stop()
	for ctx.Err() == nil {
		if err := m.cleanOnce(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "follow.clean_failed", logx.ErrorKind("store"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

func (m *Member) cleanOnce(ctx context.Context) error {
	for {
		old, err := m.Store.WithOldFiles(ctx, cleanAt)
		if err != nil || len(old) == 0 {
			return err
		}
		for _, id := range old {
			if err := m.Store.ForgetFiles(ctx, id); err != nil {
				return err
			}
			if err := files.RemoveOld(ctx, m.Files, files.Of(id)); err != nil {
				return err
			}
			if err := m.Store.FilesRemoved(ctx, id); err != nil {
				return err
			}
		}
	}
}

// moveOld puts output that an older release kept in rows into the object store, until none is left or ctx ends.
func (m *Member) moveOld(ctx context.Context) {
	for ctx.Err() == nil {
		more, err := m.moveOnce(ctx)
		if err == nil && !more {
			return
		}
		if err != nil && ctx.Err() == nil {
			logx.Event(ctx, "follow.not_moved", logx.ErrorKind("store"))
			select {
			case <-time.After(tryAgain):
			case <-ctx.Done():
			}
		}
	}
}

func (m *Member) moveOnce(ctx context.Context) (more bool, err error) {
	run, events, err := m.Store.Unmoved(ctx, unmovedAt)
	if err != nil || len(events) == 0 {
		return false, err
	}
	of := files.OfRun(run)
	size := int64(0)
	for i, e := range events {
		if size += max(e.Bytes, int64(len(e.Data))); i > 0 && size > objectBytes {
			events = events[:i]
			break
		}
		if !e.Block {
			continue
		}
		// The object of its own that a block had goes with the other files of the run.
		if events[i].Data, err = m.old(ctx, files.Output(of, e.Position), e.Bytes); errs.Is(err, "not_found") || errors.Is(err, errShort) {
			events[i].Data, events[i].Type, events[i].Stream, events[i].Block = nil, domain.EventGap, "", false
			continue
		} else if err != nil {
			return false, err
		}
		events[i].Bytes = 0
	}
	if err := files.PutPiece(ctx, m.Files, files.Pieces(of, domain.PlaceNumber{}), events); err != nil {
		return false, err
	}
	if err := m.Store.Moved(ctx, run.ID, events[len(events)-1].Position); err != nil {
		return false, err
	}
	// Another copy may have moved the same before, and the files may have been removed since.
	old, err := m.Store.Old(ctx, run.ID)
	if err == nil && old {
		err = files.RemoveOld(ctx, m.Files, files.Pieces(of, domain.PlaceNumber{}))
	}
	return true, err
}

func (m *Member) old(ctx context.Context, key string, size int64) ([]byte, error) {
	r, err := m.Files.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	b := make([]byte, size)
	if _, err = io.ReadFull(r, b); err == nil {
		return b, nil
	}
	// A connection that ended early can be tried again. An object that is too short cannot.
	found, listErr := m.Files.List(ctx, key, "")
	if listErr == nil && len(found) > 0 && found[0].Key == key && found[0].Size < size {
		err = errShort
	}
	return nil, err
}
