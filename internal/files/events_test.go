package files_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/gleipnir/internal/filestest"
)

func state(position int64, s domain.State) domain.Event {
	return domain.Event{Position: position, Type: domain.EventState, State: s}
}

func said(position int64, text string) domain.Event {
	return domain.Event{Position: position, Type: domain.EventOutput, Stream: "stdout", Data: []byte(text)}
}

func TestEvents(t *testing.T) {
	ctx := t.Context()
	s := &filestest.Store{}
	r := domain.Run{ID: "run_a"}
	l := domain.Log{Number: domain.PlaceNumber{Round: 1, Position: 7}, Marks: []domain.Event{state(1, domain.Queued), state(2, domain.Preparing), state(3, domain.Running)}}
	folder := files.Pieces(files.Of(r.ID), l.Number)
	put := func(events ...domain.Event) { require.NoError(t, files.PutPiece(ctx, s, folder, events)) }
	read := func(after int64, limit int, most int64) (out []int64) {
		t.Helper()
		events, err := files.Events(ctx, s, r, l, after, limit, most)
		require.NoError(t, err)
		for _, e := range events {
			out = append(out, e.Position)
		}
		return out
	}
	require.Equal(t, []int64{1, 2, 3}, read(0, 200, 100))
	require.Empty(t, read(3, 200, 100))
	put(said(4, "aa"), said(5, "bb"), said(6, "cc"))
	put(said(7, "dd"))
	put(said(8, "ee"), said(9, "ff"), said(10, "gg"), said(11, "hh"))
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, read(0, 200, 100))
	require.Equal(t, []int64{6, 7, 8}, read(5, 3, 100))
	require.Equal(t, []int64{6, 7}, read(5, 200, 5), "no more than so many bytes")
	require.Equal(t, []int64{6}, read(5, 200, 1), "but one event at least")
	require.Empty(t, read(11, 200, 100))
	require.Equal(t, []int64{2}, read(1, 1, 100))

	// What stands behind the first change of the state after the output was given up, and does not count.
	began := l.Marks
	l.Marks = append(began[:3:3], domain.Event{Position: 10, Type: domain.EventGap, Bytes: 4}, state(11, domain.Ending), state(12, domain.Completed))
	events, err := files.Events(ctx, s, r, l, 8, 200, 100)
	require.NoError(t, err)
	require.Equal(t, append([]domain.Event{said(9, "ff")}, l.Marks[3:]...), events)
	require.Equal(t, []int64{11}, read(10, 1, 100))
	require.Empty(t, read(12, 200, 100))

	// Nobody knows whether the output from 12 to 14 came. It did not, so gaps take its positions.
	l.Marks = append(began[:3:3], state(15, domain.Ending), state(16, domain.Completed))
	l.Doubt = &domain.Doubt{First: 12, Events: 3, Bytes: 10}
	events, err = files.Events(ctx, s, r, l, 11, 200, 100)
	require.NoError(t, err)
	gap := func(position, bytes int64) domain.Event {
		return domain.Event{Position: position, Type: domain.EventGap, Bytes: bytes}
	}
	require.Equal(t, append([]domain.Event{gap(12, 8), gap(13, 1), gap(14, 1)}, l.Marks[3:]...), events)
	require.Equal(t, []int64{13}, read(12, 1, 100))
	require.Equal(t, []int64{10, 11, 12}, read(9, 3, 100))
	require.Equal(t, []int64{15, 16}, read(14, 200, 100))
	l.Doubt = nil

	// The end of a run that a backup brought back has no position of its own.
	l.Marks = append(began[:3:3], state(0, domain.Interrupted))
	require.Equal(t, []int64{11, 12}, read(10, 200, 100))
	require.Empty(t, read(12, 200, 100))
	l.Number.Position++
	require.Equal(t, []int64{3, 4}, read(2, 200, 100))
	require.Empty(t, read(4, 200, 100))
}
