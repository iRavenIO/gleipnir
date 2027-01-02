package files

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/iRavenIO/gleipnir/internal/domain"
)

// A piece is one object with events that follow each other without a hole. Its name is the last position in it and then the first:
// the names stand in the order of the events, and a listing behind a position begins with the piece that has the next one. A piece
// is written once; a repeat writes the same.

const pieceFolder = "output/"

// Pieces is the folder of the output that was kept under a number, in the folder of a run. What another number wrote is never read.
func Pieces(of string, n domain.PlaceNumber) string { return of + pieceFolder + n.String() + "/" }

func behind(position int64) string { return fmt.Sprintf("%015d", position) }

func pieceName(first, last int64) string { return behind(last) + "-" + strconv.FormatInt(first, 10) }

type kept struct {
	Position int64  `json:"position"`
	At       int64  `json:"at"`
	Type     string `json:"type"`
	Stream   string `json:"stream,omitempty"`
	Data     []byte `json:"data,omitempty"`
	Bytes    int64  `json:"bytes,omitempty"`
	Block    bool   `json:"block,omitempty"`
	// Upto is missing for a run outside a cluster.
	Upto [2]int64 `json:"upto,omitzero"`
}

// PutPiece keeps events as one piece. There is at least one.
func PutPiece(ctx context.Context, s Store, folder string, events []domain.Event) error {
	return putPiece(ctx, s, folder+pieceName(events[0].Position, events[len(events)-1].Position), events)
}

func putPiece(ctx context.Context, s Store, key string, events []domain.Event) error {
	out := make([]kept, len(events))
	for i, e := range events {
		out[i] = kept{e.Position, e.At, e.Type, e.Stream, e.Data, e.Bytes, e.Block, e.Upto}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return s.Put(ctx, key, bytes.NewReader(b), int64(len(b)))
}

func getPiece(ctx context.Context, s Store, key string) ([]domain.Event, error) {
	r, err := s.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var in []kept
	if err := json.Unmarshal(b, &in); err != nil {
		return nil, err
	}
	out := make([]domain.Event, len(in))
	for i, e := range in {
		out[i] = domain.Event{Position: e.Position, At: e.At, Type: e.Type, Stream: e.Stream, Data: e.Data, Bytes: e.Bytes, Block: e.Block, Upto: e.Upto}
	}
	return out, nil
}

// Events gives the events of a run behind a position, in order: at most limit, and no more once their output is larger than most
// bytes. l is what the database knows, read before this.
func Events(ctx context.Context, s Store, r domain.Run, l domain.Log, after int64, limit int, most int64) ([]domain.Event, error) {
	began := 1 + slices.IndexFunc(l.Marks, func(e domain.Event) bool { return e.State == domain.Running })
	if began == 0 {
		return page(nil, l.Marks, after, limit), nil
	}
	folder := Pieces(Of(r.ID), l.Number)
	last := slices.Clone(l.Marks[began:])
	if len(last) > 0 && last[0].Position == 0 {
		n, err := LastPosition(ctx, s, folder)
		if err != nil {
			return nil, err
		}
		last[0].Position = max(n, l.Marks[began-1].Position) + 1
	}
	out := page(nil, l.Marks[:began], after, limit)
	from, size := max(after, l.Marks[began-1].Position), int64(0)
	// The output ends before the first change of the state that follows it.
	for key := folder + behind(from) + "~"; len(out) < limit && (len(last) == 0 || from+1 < last[0].Position); {
		found, err := s.List(ctx, folder, key)
		if err != nil {
			return nil, err
		}
		if len(found) == 0 {
			// The rest of the output is not there yet, or nobody knew whether it came.
			if d := l.Doubt; d != nil && len(last) > 0 {
				for p := max(from+1, d.First); p < d.First+d.Events && len(out) < limit; p++ {
					out = append(out, d.Gap(p, last[0].At))
				}
			}
			break
		}
		for _, o := range found {
			key = o.Key
			events, err := getPiece(ctx, s, o.Key)
			if err != nil {
				return nil, err
			}
			for _, e := range events {
				if e.Position <= from {
					continue
				}
				if len(last) > 0 && e.Position >= last[0].Position {
					return page(out, last, after, limit), nil
				}
				if size += int64(len(e.Data)); len(out) == limit || len(out) > 0 && size > most {
					return out, nil
				}
				out, from = append(out, e), e.Position
			}
			if len(out) == limit {
				return out, nil
			}
		}
	}
	return page(out, last, after, limit), nil
}

func page(out, more []domain.Event, after int64, limit int) []domain.Event {
	for _, e := range more {
		if e.Position > after && len(out) < limit {
			out = append(out, e)
		}
	}
	return out
}

// LastPosition is that of the last output in a folder of pieces, or zero.
func LastPosition(ctx context.Context, s Store, folder string) (int64, error) {
	_, n, err := lastPiece(ctx, s, folder)
	return n, err
}

// Last is the last output in a folder of pieces. Without any, its position is zero.
func Last(ctx context.Context, s Store, folder string) (domain.Event, error) {
	key, n, err := lastPiece(ctx, s, folder)
	if err != nil || n == 0 {
		return domain.Event{}, err
	}
	events, err := getPiece(ctx, s, key)
	if err != nil {
		return domain.Event{}, err
	}
	return events[len(events)-1], nil
}

func lastPiece(ctx context.Context, s Store, folder string) (key string, n int64, err error) {
	for {
		found, err := s.List(ctx, folder, key)
		if err != nil || len(found) == 0 {
			return key, n, err
		}
		key = found[len(found)-1].Key
		last, _, _ := strings.Cut(strings.TrimPrefix(key, folder), "-")
		if n, err = strconv.ParseInt(last, 10, 64); err != nil {
			return "", 0, err
		}
	}
}

// RemoveOld removes everything of a run but its first output: what is behind that becomes a gap.
func RemoveOld(ctx context.Context, s Store, of string) error {
	for key := ""; ; {
		found, err := s.List(ctx, of, key)
		if err != nil || len(found) == 0 {
			return err
		}
		for _, o := range found {
			key = o.Key
			if !isPiece(o.Key) {
				err = s.Delete(ctx, o.Key)
			} else {
				err = forgetBlocks(ctx, s, o.Key)
			}
			if err != nil {
				return err
			}
		}
	}
}

// isPiece tells a piece from an object of an older release, whose name in the folder of the output is a number.
func isPiece(key string) bool {
	_, name, found := strings.Cut(key, "/"+pieceFolder)
	return found && strings.Contains(name, "/")
}

func forgetBlocks(ctx context.Context, s Store, key string) error {
	events, err := getPiece(ctx, s, key)
	if err != nil {
		return err
	}
	had := false
	for i, e := range events {
		if e.Block {
			had = true
			events[i] = domain.Event{Position: e.Position, At: e.At, Type: domain.EventGap, Bytes: int64(len(e.Data))}
		}
	}
	if !had {
		return nil
	}
	return putPiece(ctx, s, key, events)
}
