// Package filestest is for tests only: a stand-in for the object store in memory.
package filestest

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing/iotest"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
)

// Store is the stand-in.
type Store struct {
	mu   sync.Mutex
	down bool
	// refuse is how many writes are refused next.
	refuse int
	// lose is how many writes are kept next without an answer.
	lose int
	// cut is how many reads break off next.
	cut int
	has map[string][]byte
}

// Down makes every request fail.
func (s *Store) Down(on bool) { s.mu.Lock(); defer s.mu.Unlock(); s.down = on }

// Keys lists what is there.
func (s *Store) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	for k := range s.has {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// Refuse makes the next n writes fail.
func (s *Store) Refuse(n int) { s.mu.Lock(); defer s.mu.Unlock(); s.refuse = n }

// Lose keeps the next n writes and gives no answer to them.
func (s *Store) Lose(n int) { s.mu.Lock(); defer s.mu.Unlock(); s.lose = n }

// Cut makes the next n reads break off in the middle.
func (s *Store) Cut(n int) { s.mu.Lock(); defer s.mu.Unlock(); s.cut = n }

func (s *Store) away() error {
	if s.down {
		return errs.New("store_unavailable", map[string]any{"store": "object"})
	}
	return nil
}

// Put writes an object of exactly size bytes.
func (s *Store) Put(_ context.Context, key string, r io.Reader, size int64) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(b)) != size {
		return io.ErrUnexpectedEOF
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.has == nil {
		s.has = map[string][]byte{}
	}
	if err := s.away(); err != nil {
		return err
	}
	if s.refuse > 0 {
		s.refuse--
		return errs.New("store_unavailable", map[string]any{"store": "object"})
	}
	s.has[key] = b
	if s.lose > 0 {
		s.lose--
		return errs.New("store_unavailable", map[string]any{"store": "object"})
	}
	return nil
}

// Get opens an object.
func (s *Store) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, there := s.has[key]
	if err := s.away(); err != nil {
		return nil, err
	}
	if !there {
		return nil, errs.New("not_found")
	}
	if s.cut > 0 {
		s.cut--
		return io.NopCloser(io.MultiReader(bytes.NewReader(b[:len(b)/2]), iotest.ErrReader(io.ErrUnexpectedEOF))), nil
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// Delete removes an object.
func (s *Store) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.has, key)
	return s.away()
}

// List gives two objects at once at most, so that a caller has to ask again.
func (s *Store) List(_ context.Context, prefix, after string) ([]blob.Object, error) {
	keys := s.Keys()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []blob.Object
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) && k > after && len(out) < 2 {
			out = append(out, blob.Object{Key: k, Size: int64(len(s.has[k]))})
		}
	}
	return out, s.away()
}
