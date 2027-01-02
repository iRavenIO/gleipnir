// Package ledgertest has a ledger for tests: it keeps what it is told.
package ledgertest

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/send"
)

// Told is one act, with how it ended.
type Told struct {
	// Event is what was told before the act, and End what the act made of it.
	Event, End send.Event
	// Err is the error of the act.
	Err error
}

// Book is a ledger.Teller.
type Book struct {
	mu     sync.Mutex
	acts   []Told
	refuse error
}

// Refuse refuses each act and each event from now on, until it is called with nil.
func (b *Book) Refuse(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refuse = err
}

func (b *Book) refused() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.refuse
}

// Around keeps the act.
func (b *Book) Around(_ context.Context, e send.Event, do func(end *send.Event) error) error {
	if err := b.refused(); err != nil {
		return err
	}
	end := e
	err := do(&end)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.acts = append(b.acts, Told{e, end, err})
	return err
}

// Keep keeps the events.
func (b *Book) Keep(_ context.Context, events ...send.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.refuse != nil {
		return b.refuse
	}
	for _, e := range events {
		b.acts = append(b.acts, Told{Event: e, End: e})
	}
	return nil
}

// Acts gives what was told.
func (b *Book) Acts() []Told {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Told{}, b.acts...)
}

// Attrs builds the record of an event as the sender does, and gives what it says.
func Attrs(t testing.TB, e send.Event) map[string]any {
	t.Helper()
	source := e.SourceID
	if source == "" {
		source = "one"
	}
	made, err := record.ServiceEvent{DeviceID: "0198c0de-0000-7000-8000-000000000001", EventID: "0198c0de-0000-7000-8000-000000000002",
		Stream: "run_01MBB47F4BDZR3XKXT1P3VH0KQ", Seq: 1, Ts: 1, SeenTs: 1, Action: e.Action, Outcome: "ok", Trust: record.TrustService,
		Source: "gleipnir", SourceID: source, Actor: e.Actor, Targets: e.Targets, Attrs: e.Attrs}.Make()
	require.NoError(t, err, "an event that makes no record would refuse its act")
	var out struct {
		Attrs map[string]any `json:"attrs"`
	}
	require.NoError(t, json.Unmarshal(made.Bytes, &out))
	return out.Attrs
}
