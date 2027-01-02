package output

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

func TestOutput_ManySmallPieces_AreKeptInBlocks(t *testing.T) {
	now := int64(1)
	o := &Buffer{Now: func() int64 { return now }}
	for i := range Pieces + 1000 {
		o.Write([]string{Out, Err}[i%2], []byte("ab"))
	}
	waiting := o.Take(false)
	require.Len(t, waiting, Pieces+2)
	require.Equal(t, strings.Repeat("ab", 500), string(waiting[Pieces].Data))
	require.True(t, waiting[Pieces+1].Block)
	require.Zero(t, o.Left())
	writes := 0
	for ; len(waiting) > 0; writes++ {
		waiting = waiting[len(OneObject(waiting)):]
	}
	require.Equal(t, Pieces/ObjectEvents+1, writes)

	// A block waits until it is full or old, or until the end.
	o.Write(Out, []byte("a"))
	require.Empty(t, o.Take(false))
	now += BlockWait.Milliseconds()
	require.Len(t, o.Take(false), 1)
	o.Write(Out, []byte("a"))
	require.Len(t, o.Take(true), 1)
	o.Write(Out, make([]byte, Block+1))
	require.Len(t, o.Take(false), 2)

	o = &Buffer{Now: func() int64 { return 1 }}
	o.Write(Out, make([]byte, First+Block))
	require.Len(t, OneObject(o.Take(false)), First/Piece)
}

func TestOutput_AGapStandsWhereItsBytesWere(t *testing.T) {
	o := &Buffer{Now: func() int64 { return 1 }}
	o.Resume(3, [2]int64{Keep - 4, 1})
	o.Write(Out, []byte("a"))
	o.Gap(Err, 7)
	o.Write(Out, []byte("bcd"))
	o.Write(Err, []byte("ef"))
	o.Gap(Out, 2)
	require.EqualValues(t, 3, o.Size())
	o.Close()
	o.Close()
	got, upto := o.Take(true), [2]int64{}
	require.Equal(t, []domain.Event{
		{At: 1, Type: domain.EventOutput, Stream: Out, Data: []byte("a"), Block: true},
		{At: 1, Type: domain.EventGap, Stream: Err, Bytes: 7},
		{At: 1, Type: domain.EventOutput, Stream: Out, Data: []byte("bc"), Block: true},
		{At: 1, Type: domain.EventGap, Stream: Out, Bytes: 3},
		{At: 1, Type: domain.EventGap, Stream: Err, Bytes: 2},
	}, got, "a run keeps so much and no more")
	for _, e := range got {
		upto = Upto(upto, e)
	}
	require.Equal(t, [2]int64{6, 9}, upto)
	require.Zero(t, o.Left())
}
