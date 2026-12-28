package raftstore

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/kube"
)

// Create begins a snapshot. It counts when its Close came back without an error.
func (s *Store) Create(version raft.SnapshotVersion, index, term uint64, configuration raft.Configuration, configurationIndex uint64,
	_ raft.Transport) (raft.SnapshotSink, error) {
	if version != 1 {
		return nil, fmt.Errorf("raftstore: a snapshot of the version %d", version)
	}
	s.write.Lock()
	defer s.write.Unlock()
	if err := s.speaks(); err != nil {
		return nil, err
	}
	s.number++
	return &sink{s: s, round: s.head.Round, snapshot: snapshot{Meta: raft.SnapshotMeta{Version: version, Index: index, Term: term,
		ID:            fmt.Sprintf("%d-%d-%d-%d", term, index, s.head.Turn, s.number),
		Configuration: configuration, ConfigurationIndex: configurationIndex}}}, nil
}

func (s *Store) List() ([]*raft.SnapshotMeta, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []*raft.SnapshotMeta{}
	for _, v := range s.head.Snapshots {
		m := v.Meta
		out = append(out, &m)
	}
	return out, nil
}

func (s *Store) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	i := slices.IndexFunc(s.head.Snapshots, func(v snapshot) bool { return v.Meta.ID == id })
	if i < 0 {
		return nil, nil, fmt.Errorf("raftstore: there is no snapshot %s", id)
	}
	v := s.head.Snapshots[i]
	return &v.Meta, &reader{s: s, parts: v.Parts, left: v.Meta.Size}, nil
}

type reader struct {
	s     *Store
	parts []part
	b     []byte
	left  int64
}

func (r *reader) Read(b []byte) (int, error) {
	for len(r.b) == 0 {
		if len(r.parts) == 0 {
			if r.left != 0 {
				return 0, ErrBroken
			}
			return 0, io.EOF
		}
		o, err := r.s.get(r.parts[0].name())
		if errors.Is(err, kube.ErrNotFound) {
			return 0, fmt.Errorf("%w: %s", ErrBroken, r.parts[0].name())
		} else if err != nil {
			return 0, err
		}
		r.b, r.parts = o.Data, r.parts[1:]
	}
	n := copy(b, r.b)
	r.b, r.left = r.b[n:], r.left-int64(n)
	return n, nil
}

func (r *reader) Close() error { return nil }

type sink struct {
	s *Store
	snapshot
	round uint64
	b     []byte
	ended bool
	err   error
}

func (k *sink) ID() string { return k.Meta.ID }

func (k *sink) Write(b []byte) (int, error) {
	if k.ended {
		return 0, errors.New("raftstore: the snapshot is closed")
	}
	k.b = append(k.b, b...)
	k.Meta.Size += int64(len(b))
	for len(k.b) >= partBytes && k.err == nil {
		k.err = k.put(k.b[:partBytes])
		k.b = k.b[partBytes:]
	}
	if k.err != nil {
		return 0, k.err
	}
	return len(b), nil
}

func (k *sink) put(b []byte) error {
	k.s.write.Lock()
	defer k.s.write.Unlock()
	if err := k.s.speaks(); err != nil {
		return err
	}
	p, err := k.s.put(slices.Clone(b))
	if err == nil {
		k.Parts = append(k.Parts, p)
	}
	return err
}

// Close names the snapshot in the head. The two newest stay.
func (k *sink) Close() error {
	if k.ended {
		return k.err
	}
	if k.err == nil && len(k.b) > 0 {
		k.err = k.put(k.b)
	}
	if k.err != nil {
		return errors.Join(k.err, k.Cancel())
	}
	k.ended = true
	k.s.write.Lock()
	defer k.s.write.Unlock()
	if k.s.head.Round != k.round {
		k.drop()
		k.err = ErrRound
		return k.err
	}
	// What the head does not name after this goes.
	k.drop()
	k.err = k.s.change(k.s.log, func(h *head) {
		// Of two at one position the newer one comes first, since the library opens what it just closed.
		h.Snapshots = slices.Insert(h.Snapshots, 0, k.snapshot)
		slices.SortStableFunc(h.Snapshots, byAge)
		h.Snapshots = h.Snapshots[:min(len(h.Snapshots), snapshots)]
	})
	return k.err
}

func byAge(a, b snapshot) int {
	return cmp.Or(cmp.Compare(b.Meta.Index, a.Meta.Index), cmp.Compare(b.Meta.Term, a.Meta.Term))
}

// Cancel forgets the snapshot. Its objects go with the next change.
func (k *sink) Cancel() error {
	if k.ended {
		return nil
	}
	k.ended = true
	k.s.write.Lock()
	defer k.s.write.Unlock()
	k.drop()
	return nil
}

func (k *sink) drop() {
	for _, p := range k.Parts {
		k.s.loose[p] = true
	}
}
