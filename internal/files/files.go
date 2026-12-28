// Package files says where the files of a run lie in the object store.
package files

import (
	"context"
	"io"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/ids"
)

// Store is Gleipnir's part of the object store.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
}

// OfRun is the folder of all files of a run. That of a run of a set lies in the folder of the set.
func OfRun(r domain.Run) string {
	if r.Set != "" {
		return Of(r.Set) + Of(r.ID)
	}
	return Of(r.ID)
}

// Of is the folder of all files of a set, or of a run that belongs to none.
func Of(id string) string {
	if ids.Valid(id, "set") {
		return "sets/" + id + "/"
	}
	return "runs/" + id + "/"
}

// Input is the folder of the parts of an input, in the folder of a run or a set.
func Input(of, input string) string { return of + "inputs/" + input + "/" }

// Output is where an older release kept the output of the event at a position, in the folder of a run.
func Output(of string, position int64) string {
	return of + "output/" + strconv.FormatInt(position, 10)
}

// Result is a part of the result, in the folder of a run, by its number, since its name is the caller's text.
func Result(of string, number int) string { return of + "result/" + strconv.Itoa(number) }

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
