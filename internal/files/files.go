// Package files says where the files of a run lie in the object store.
package files

import (
	"context"
	"io"
	"strconv"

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

// Of is the folder of all files of a run or a set.
func Of(id string) string {
	if ids.Valid(id, "set") {
		return "sets/" + id + "/"
	}
	return "runs/" + id + "/"
}

// Input is the folder of the parts of an input of a run or a set.
func Input(id, input string) string { return Of(id) + "inputs/" + input + "/" }

// Output is the output that the event at a position holds.
func Output(run string, position int64) string {
	return Of(run) + "output/" + strconv.FormatInt(position, 10)
}

// Result is a part of the result, by its number, since its name is the caller's text.
func Result(run string, number int) string { return Of(run) + "result/" + strconv.Itoa(number) }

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
