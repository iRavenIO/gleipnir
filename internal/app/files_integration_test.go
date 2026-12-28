//go:build integration && fakeplace

package app

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/files"
)

// withFolder sends a run whose folder is the archive in, in three parts, the second of them twice.
func (s *setup) withFolder(token string, in []byte, script string, outputs ...string) string {
	s.t.Helper()
	sum := sha256.Sum256(in)
	request, err := json.Marshal(map[string]any{"kind": "command", "image": "standard", "command": []string{"sh", "-c", script}, "outputs": append([]string{}, outputs...),
		"inputs": map[string]any{"workspace": map[string]any{"bytes": len(in), "sha256": hex.EncodeToString(sum[:])}}})
	require.NoError(s.t, err)
	id := s.send(token, string(request))
	at := runs + "/" + id + "/inputs/workspace"
	third := len(in) / 3
	for _, part := range [][2]int{{0, third}, {third, 2 * third}, {third, 2 * third}, {2 * third, len(in)}} {
		status, out := s.call(token, "PUT", fmt.Sprintf("%s?position=%d", at, part[0]), "", string(in[part[0]:part[1]]))
		require.Equal(s.t, 200, status, out)
		require.EqualValues(s.t, part[1], out["bytes"])
	}
	return id
}

func (s *setup) result(token, id, part string) string {
	s.t.Helper()
	status, raw := s.raw(token, "GET", runs+"/"+id+"/result/"+part, "", "")
	require.Equal(s.t, 200, status, string(raw))
	return string(raw)
}

func TestFiles_AFolderGoesIn_TheChangesComeOut(t *testing.T) {
	s := prepare(t)
	s.migrate()
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	follow.drain()
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})

	folder := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(folder, "there.txt"), []byte("was here\n"), 0o644))
	var in bytes.Buffer
	require.NoError(t, archive.Pack(&in, folder))

	id := s.withFolder(me, in.Bytes(), "cat there.txt; echo hi > a.txt")
	r := s.ended(me, id)
	require.Equal(t, "completed", r["state"], r["cause"])
	require.Equal(t, "was here\n", s.output(me, id))
	patch := s.result(me, id, "patch")
	require.Equal(t, 1, strings.Count(patch, "diff --git"))
	require.Contains(t, patch, "diff --git a/a.txt b/a.txt\nnew file mode 100644\n")
	require.Contains(t, patch, "\n+hi\n")
	_, out := s.call(me, "GET", runs+"/"+id+"/result", "", "")
	sum := sha512.Sum384([]byte(patch))
	require.Equal(t, map[string]any{"bytes": float64(len(patch)), "sha384": hex.EncodeToString(sum[:])}, out["patch"])

	id = s.withFolder(me, in.Bytes(), "mkdir out; head -c 20000000 /dev/zero > out/big; exit 3", "out/big", "none")
	require.Equal(t, "failed", s.ended(me, id)["state"])
	require.Len(t, s.result(me, id, "out/big"), 20000000)

	for rule, h := range map[string]tar.Header{
		"path_outside": {Name: "../a", Typeflag: tar.TypeReg},
		"link_outside": {Name: "a", Typeflag: tar.TypeSymlink, Linkname: "../../etc"},
		"device":       {Name: "a", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3},
		"too_large":    {Name: "a", Typeflag: tar.TypeReg, Size: 2<<30 + 1},
	} {
		var bad bytes.Buffer
		w := tar.NewWriter(&bad)
		require.NoError(t, w.WriteHeader(&h))
		r := s.ended(me, s.withFolder(me, bad.Bytes(), "echo never"))
		require.Equal(t, "failed", r["state"])
		require.Contains(t, r["cause"], "refused by the rule "+rule+":")
	}
}

// half ends its context in the midst of the file.
type half struct {
	*os.File
	stop context.CancelFunc
}

func (h half) ReadAt(p []byte, at int64) (int, error) {
	if at > 0 {
		h.stop()
	}
	return h.File.ReadAt(p, at)
}

// A file above the size of a part goes in several, and what a broken upload left does no harm to the next one.
func TestObjects_LargeUploadAgain_IsWhole(t *testing.T) {
	s := prepare(t)
	objects := s.stack.Blob(product)
	f, err := os.Create(filepath.Join(t.TempDir(), "large"))
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	want := sha256.New()
	for i := range 40 {
		_, err := io.MultiWriter(f, want).Write(bytes.Repeat([]byte{byte(i)}, 1<<20))
		require.NoError(t, err)
	}
	const size = 40 << 20
	key := files.Result(files.Of("run_a"), 0)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	require.Error(t, objects.Put(ctx, key, half{f, stop}, size))
	_, err = objects.Get(t.Context(), key)
	require.Error(t, err, "nothing is there before the whole is")
	for range 2 {
		_, err := f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		require.NoError(t, objects.Put(t.Context(), key, f, size))
		r, err := objects.Get(t.Context(), key)
		require.NoError(t, err)
		got := sha256.New()
		n, err := io.Copy(got, r)
		require.NoError(t, errors.Join(err, r.Close()))
		require.EqualValues(t, size, n)
		require.Equal(t, want.Sum(nil), got.Sum(nil))
	}
}

func TestOutput_IsNeverLost(t *testing.T) {
	s := prepare(t)
	s.migrate()
	api, follow := s.start("api"), s.start("follow")
	api.drain()
	follow.drain()
	s.url = "http://" + api.public
	me := s.issuer.Token(t, map[string]any{"role": "admin"})

	quick := map[string]string{}
	for i := range 100 {
		quick[s.create(me, 60, fmt.Sprintf("echo first %d; echo last %d >&2", i, i))] = fmt.Sprint(i)
	}
	for id, i := range quick {
		require.Equal(t, "completed", s.ended(me, id)["state"])
		said := s.output(me, id)
		require.Contains(t, said, "first "+i+"\n")
		require.Contains(t, said, "last "+i+"\n")
		require.Len(t, said, len("first \nlast \n")+2*len(i))
	}

	const kept = 64 << 20
	id := s.create(me, 600, fmt.Sprintf("head -c %d /dev/zero", kept+1000))
	r := s.ended(me, id)
	require.Equal(t, "completed", r["state"], r["cause"])
	var said, gap int
	for after := int64(0); ; {
		_, raw := s.raw(me, "GET", fmt.Sprintf("%s/%s/events?after=%d&limit=200", runs, id, after), "", "")
		var page struct {
			Events []struct {
				Position int64
				Data     []byte
				Bytes    int
			}
		}
		require.NoError(t, json.Unmarshal(raw, &page))
		if len(page.Events) == 0 {
			break
		}
		for _, e := range page.Events {
			after++
			require.Equal(t, after, e.Position)
			said += len(e.Data)
			gap += e.Bytes
		}
	}
	require.Equal(t, kept, said)
	require.Equal(t, 1000, gap)
}
