package follow

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
)

// ends is the content of an end.json.
type ends struct {
	Name       string           `json:"name"`
	End        domain.LineState `json:"end"`
	Cause      *string          `json:"cause"`
	ExitStatus *int64           `json:"exit_status"`
}

// planned is the folder of a set for its plan. A folder in which the report has no room for the lines is refused here,
// before any line runs.
func (t *trip) planned(ctx context.Context) (io.ReadCloser, error) { return t.with(ctx, nil) }

// reported is the folder of a set with what its lines gave, in the folder lines.
func (t *trip) reported(ctx context.Context) (io.ReadCloser, error) {
	lines, err := t.m.Store.LineEnds(ctx, t.run.Set)
	if err != nil {
		return nil, errFetch
	}
	return t.with(ctx, lines)
}

func (t *trip) with(ctx context.Context, lines []domain.LineEnd) (io.ReadCloser, error) {
	folder, err := t.workspace(ctx)
	if err != nil {
		return nil, err
	}
	r, w := io.Pipe()
	go func() {
		out := tar.NewWriter(w)
		err := archive.Copy(ctx, folder, out, domain.LinesFolder)
		_ = folder.Close()
		for _, l := range lines {
			if err == nil {
				err = t.line(ctx, out, l)
			}
		}
		if err == nil {
			err = out.Close()
		}
		_ = w.CloseWithError(err)
	}()
	return r, nil
}

func (t *trip) line(ctx context.Context, out *tar.Writer, l domain.LineEnd) error {
	at := domain.LinesFolder + "/" + l.Name + "/"
	b, err := json.Marshal(ends{l.Name, l.State, l.Cause, l.ExitStatus})
	if err != nil {
		return err
	}
	if err := out.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: at + domain.EndFile, Mode: 0o644, Size: int64(len(b))}); err != nil {
		return err
	}
	if _, err := out.Write(b); err != nil {
		return err
	}
	for _, p := range l.Outputs {
		if err := out.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: at + p.Name, Mode: 0o644, Size: p.Bytes}); err != nil {
			return err
		}
		if p.Bytes == 0 {
			continue
		}
		r, err := t.m.Files.Get(ctx, files.Result(files.OfRun(domain.Run{ID: l.Run, Set: t.run.Set}), p.Number))
		if err != nil {
			return errFetch
		}
		_, err = io.CopyN(out, r, p.Bytes)
		if err := errors.Join(err, r.Close()); err != nil {
			return errFetch
		}
	}
	return nil
}
