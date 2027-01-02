package placement

import (
	"context"
	"sync"

	"github.com/hashicorp/raft"

	"github.com/iRavenIO/gleipnir/internal/raftstore"
)

type memory struct {
	*raft.InmemStore
	*raft.InmemSnapshotStore
	mu      sync.Mutex
	round   uint64
	carried []byte
	lost    chan struct{}
}

// Memory keeps a log as long as the process lives. It is for tests and for the member of the kind fake.
func Memory(round uint64) Stores {
	return &memory{InmemStore: raft.NewInmemStore(), InmemSnapshotStore: raft.NewInmemSnapshotStore(), round: round, lost: make(chan struct{})}
}

func (m *memory) Round() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.round
}

func (m *memory) Carried() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.carried
}

func (m *memory) Reset(round uint64, carry []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if round <= m.round {
		return raftstore.ErrRound
	}
	m.InmemStore, m.InmemSnapshotStore, m.round, m.carried = raft.NewInmemStore(), raft.NewInmemSnapshotStore(), round, carry
	return nil
}

func (m *memory) Lost() <-chan struct{} { return m.lost }

// Sweep has nothing to do: nothing is left behind here.
func (m *memory) Sweep(context.Context) error { return nil }

func (m *memory) Close() {}
