package api

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"io"
	"net/http"
	"slices"
	"strconv"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
)

const pieceHash = "Gleipnir-Piece-SHA256"

// resultOf finds the run that the member has and the part of its result that the address names, without its size and hash.
func (h *Handlers) resultOf(r *http.Request) (domain.Placement, domain.ResultPart, error) {
	on, _, err := h.had(r)
	if err != nil {
		return on, domain.ResultPart{}, err
	}
	run, err := h.Store.Bringing(r.Context(), on)
	if err != nil {
		return on, domain.ResultPart{}, memberFault(err)
	}
	n, err := strconv.Atoi(r.PathValue("part"))
	switch {
	case err != nil || n < 0 || n > len(run.Outputs) || strconv.Itoa(n) != r.PathValue("part"):
		return on, domain.ResultPart{}, httpx.Invalid("part")
	case n == 0:
		return on, domain.ResultPart{Name: domain.PatchPart}, nil
	}
	return on, domain.ResultPart{Number: n, Name: run.Outputs[n-1]}, nil
}

// resultPiece takes one piece. It is no part of the result before resultWhole.
func (h *Handlers) resultPiece(w http.ResponseWriter, r *http.Request) error {
	on, p, err := h.resultOf(r)
	if err != nil {
		return err
	}
	position, err := strconv.ParseInt(r.PathValue("position"), 10, 64)
	if err != nil || position < 0 {
		return httpx.Invalid("position")
	}
	size := r.ContentLength
	if size < 1 || size > mostPart || size > domain.MostOutputs-position {
		return httpx.Invalid("Content-Length")
	}
	key := files.ResultPiece(files.ResultPieces(files.Of(on.Run), on.Number, p.Number), position)
	sum := sha256.New()
	if err := h.Files.Put(r.Context(), key, io.TeeReader(r.Body, sum), size); err != nil {
		return err
	}
	if hex.EncodeToString(sum.Sum(nil)) != r.Header.Get(pieceHash) {
		if err := h.Files.Delete(context.WithoutCancel(r.Context()), key); err != nil {
			return err
		}
		return httpx.Invalid(pieceHash)
	}
	return nothing(w)
}

// resultWhole makes one object of the pieces, if they are what the member says, and then the part of the result.
func (h *Handlers) resultWhole(w http.ResponseWriter, r *http.Request) error {
	on, p, err := h.resultOf(r)
	if err != nil {
		return err
	}
	var in struct {
		Bytes  int64  `json:"bytes"`
		SHA384 string `json:"sha384"`
	}
	if err := httpx.Decode(r, &in, httpx.MaxBody); err != nil {
		return err
	}
	p.Bytes, p.SHA384 = in.Bytes, in.SHA384
	kept, err := h.Store.Result(r.Context(), on.Run)
	if err != nil {
		return err
	}
	if slices.Contains(kept, p) {
		return nothing(w)
	}
	left := int64(domain.MostOutputs)
	for _, k := range kept {
		if k.Number == p.Number {
			return httpx.Invalid("part")
		}
		if k.Number > 0 && p.Number > 0 {
			left -= k.Bytes
		}
	}
	if in.Bytes < 0 || in.Bytes > left {
		return httpx.Invalid("bytes")
	}
	folder := files.ResultPieces(files.Of(on.Run), on.Number, p.Number)
	all, have, err := files.Joined(r.Context(), h.Files, folder)
	if err != nil {
		return err
	}
	defer func() { _ = all.Close() }()
	if have != in.Bytes {
		return errs.New("wrong_position", map[string]any{"bytes": have})
	}
	sum := sha512.New384()
	key := files.Result(files.Of(on.Run), p.Number)
	if in.Bytes > 0 {
		if err := h.Files.Put(r.Context(), key, io.TeeReader(all, sum), in.Bytes); err != nil {
			return away(err)
		}
	}
	if hex.EncodeToString(sum.Sum(nil)) != in.SHA384 {
		if err := h.Files.Delete(context.WithoutCancel(r.Context()), key); err != nil {
			return err
		}
		return httpx.Invalid("sha384")
	}
	if err := h.Store.KeepPart(r.Context(), on, p); err != nil {
		return memberFault(err)
	}
	// What stays goes with the files of the run.
	_ = files.RemoveAll(context.WithoutCancel(r.Context()), h.Files, folder)
	return nothing(w)
}
