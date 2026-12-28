package raftstore

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/kube"
)

type entry struct {
	Index      uint64       `json:"index"`
	Term       uint64       `json:"term"`
	Type       raft.LogType `json:"type,omitempty"`
	Data       []byte       `json:"data,omitempty"`
	Extensions []byte       `json:"extensions,omitempty"`
	At         time.Time    `json:"at"`
}

// IsMonotonic says that the log has no gaps.
func (s *Store) IsMonotonic() bool { return true }

func (s *Store) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.log) == 0 {
		return 0, nil
	}
	return s.log[0].Index, nil
}

func (s *Store) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.last(), nil
}

func (s *Store) last() uint64 {
	if len(s.log) == 0 {
		return 0
	}
	return s.log[len(s.log)-1].Index
}

func (s *Store) GetLog(index uint64, log *raft.Log) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.log) == 0 || index < s.log[0].Index || index > s.last() {
		return raft.ErrLogNotFound
	}
	*log = s.log[index-s.log[0].Index]
	return nil
}

func (s *Store) StoreLog(log *raft.Log) error { return s.StoreLogs([]*raft.Log{log}) }

// StoreLogs keeps all of the entries or none.
func (s *Store) StoreLogs(logs []*raft.Log) error {
	s.write.Lock()
	defer s.write.Unlock()
	if err := s.speaks(); err != nil {
		return err
	}
	if len(logs) == 0 {
		return nil
	}
	log := slices.Clip(s.log)
	last := s.last()
	var texts [][]byte
	var spans []span
	for _, l := range logs {
		if last != 0 && l.Index != last+1 {
			return fmt.Errorf("raftstore: the entry %d cannot follow %d", l.Index, last)
		}
		last = l.Index
		b, err := json.Marshal(entry{l.Index, l.Term, l.Type, l.Data, l.Extensions, l.AppendedAt})
		if err != nil {
			return err
		}
		if len(b) > mostBytes {
			return ErrTooLarge
		}
		kept := *l
		kept.Data, kept.Extensions = slices.Clone(l.Data), slices.Clone(l.Extensions)
		log = append(log, kept)
		if n := len(texts) - 1; n >= 0 && len(texts[n])+len(b) < partBytes {
			texts[n] = append(append(texts[n], '\n'), b...)
			spans[n].Last = l.Index
			continue
		}
		texts, spans = append(texts, b), append(spans, span{First: l.Index, Last: l.Index})
	}
	for i, b := range texts {
		p, err := s.put(b)
		if err != nil {
			for _, w := range spans[:i] {
				s.loose[w.part] = true
			}
			return err
		}
		spans[i].part = p
	}
	return s.change(log, func(h *head) { h.Entries = append(h.Entries, spans...) })
}

// DeleteRange deletes from one end of the log. An object that holds an entry which stays is kept, and the head says which of it counts.
func (s *Store) DeleteRange(from, to uint64) error {
	s.write.Lock()
	defer s.write.Unlock()
	if err := s.speaks(); err != nil {
		return err
	}
	if len(s.log) == 0 {
		return nil
	}
	first, last := s.log[0].Index, s.last()
	from, to = max(from, first), min(to, last)
	if from > to {
		return nil
	}
	if from > first && to < last {
		return errors.New("raftstore: a range in the middle of the log cannot be deleted")
	}
	stays := func(i uint64) bool { return i < from || i > to }
	log := slices.DeleteFunc(slices.Clone(s.log), func(l raft.Log) bool { return !stays(l.Index) })
	return s.change(log, func(h *head) {
		var spans []span
		for _, e := range h.Entries {
			if from == first {
				e.First = max(e.First, to+1)
			} else {
				e.Last = min(e.Last, from-1)
			}
			if e.First <= e.Last {
				spans = append(spans, e)
			}
		}
		h.Entries = spans
	})
}

// readEntries reads the objects of the log, some of them at a time.
func (s *Store) readEntries(spans []span) ([]raft.Log, error) {
	found, errs := make([][]raft.Log, len(spans)), make([]error, len(spans))
	var wait sync.WaitGroup
	free := make(chan struct{}, readAt)
	for i, e := range spans {
		free <- struct{}{}
		wait.Go(func() {
			defer func() { <-free }()
			if found[i], errs[i] = s.readSpan(e); errs[i] != nil {
				// The store is not opened, so the others need not try on.
				s.stop()
			}
		})
	}
	wait.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	log := slices.Concat(found...)
	for i := range log {
		if log[i].Index != log[0].Index+uint64(i) {
			return nil, ErrBroken
		}
	}
	return log, nil
}

func (s *Store) readSpan(e span) (out []raft.Log, err error) {
	o, err := s.get(e.name())
	if errors.Is(err, kube.ErrNotFound) {
		return nil, fmt.Errorf("%w: %s", ErrBroken, e.name())
	} else if err != nil {
		return nil, err
	}
	for line := range bytes.SplitSeq(o.Data, []byte{'\n'}) {
		var l entry
		if err := json.Unmarshal(line, &l); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrBroken, e.name())
		}
		if l.Index >= e.First && l.Index <= e.Last {
			out = append(out, raft.Log{Index: l.Index, Term: l.Term, Type: l.Type, Data: l.Data, Extensions: l.Extensions, AppendedAt: l.At})
		}
	}
	if uint64(len(out)) != e.Last-e.First+1 {
		return nil, fmt.Errorf("%w: %s", ErrBroken, e.name())
	}
	return out, nil
}

func (s *Store) Set(key, val []byte) error {
	s.write.Lock()
	defer s.write.Unlock()
	return s.change(s.log, func(h *head) { h.Values[string(key)] = slices.Clone(val) })
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.head.Values[string(key)]), nil
}

func (s *Store) SetUint64(key []byte, val uint64) error {
	return s.Set(key, binary.BigEndian.AppendUint64(nil, val))
}

func (s *Store) GetUint64(key []byte) (uint64, error) {
	b, err := s.Get(key)
	if err != nil || len(b) == 0 {
		return 0, err
	}
	if len(b) != 8 {
		return 0, errors.New("raftstore: the value is no number")
	}
	return binary.BigEndian.Uint64(b), nil
}
