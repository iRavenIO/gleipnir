// Package files says where the files of a run lie in the object store.
package files

import (
	"context"
	"errors"
	"io"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/blob"
)

// Store is Gleipnir's part of the object store.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
}

// Of is the folder of all files of a run.
func Of(run string) string { return "runs/" + run + "/" }

// Input is the folder of the parts of an input, in the folder of a run.
func Input(of, input string) string { return of + "inputs/" + input + "/" }

// Output is where an older release kept the output of the event at a position, in the folder of a run.
func Output(of string, position int64) string {
	return of + "output/" + strconv.FormatInt(position, 10)
}

// Result is a part of the result, in the folder of a run, by its number, since its name is the caller's text.
func Result(of string, number int) string { return of + "result/" + strconv.Itoa(number) }

// ResultPieces is the folder of the pieces of one part that a member sends, in the folder of a run. Another placement has other ones.
func ResultPieces(of string, n domain.PlaceNumber, number int) string {
	return of + "result-pieces/" + n.String() + "/" + strconv.Itoa(number) + "/"
}

// ResultPiece is the piece at a position. The names sort by it.
func ResultPiece(folder string, position int64) string { return folder + behind(position) }

// Joined reads the pieces of a folder one after another. It gives how many bytes they have without a hole from the first one.
func Joined(ctx context.Context, s Store, folder string) (io.ReadCloser, int64, error) {
	var keys []string
	var size int64
	for after := ""; ; {
		found, err := s.List(ctx, folder, after)
		if err != nil {
			return nil, 0, err
		}
		if len(found) == 0 {
			return &joined{ctx: ctx, from: s, keys: keys}, size, nil
		}
		for _, o := range found {
			after = o.Key
			if o.Key == ResultPiece(folder, size) {
				keys, size = append(keys, o.Key), size+o.Size
			}
		}
	}
}

type joined struct {
	ctx  context.Context
	from Store
	keys []string
	now  io.ReadCloser
}

func (j *joined) Read(p []byte) (int, error) {
	for {
		if j.now == nil {
			if len(j.keys) == 0 {
				return 0, io.EOF
			}
			r, err := j.from.Get(j.ctx, j.keys[0])
			if err != nil {
				return 0, err
			}
			j.now, j.keys = r, j.keys[1:]
		}
		n, err := j.now.Read(p)
		if errors.Is(err, io.EOF) {
			_ = j.Close()
			err = nil
		}
		if n > 0 || err != nil {
			return n, err
		}
	}
}

func (j *joined) Close() error {
	if j.now != nil {
		_ = j.now.Close()
		j.now = nil
	}
	return nil
}

// RemoveAll removes everything whose key begins with prefix.
func RemoveAll(ctx context.Context, s Store, prefix string) error {
	for {
		found, err := s.List(ctx, prefix, "")
		if err != nil || len(found) == 0 {
			return err
		}
		for _, o := range found {
			if err := s.Delete(ctx, o.Key); err != nil {
				return err
			}
		}
	}
}
