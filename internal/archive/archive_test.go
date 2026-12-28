package archive

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type item struct {
	header  tar.Header
	content string
}

func file(name, content string) item {
	return item{tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}, content}
}

func symlink(name, target string) item {
	return item{tar.Header{Name: name, Typeflag: tar.TypeSymlink, Linkname: target}, ""}
}

func folder(name string) item { return item{tar.Header{Name: name, Typeflag: tar.TypeDir}, ""} }

func made(t *testing.T, items ...item) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, i := range items {
		require.NoError(t, w.WriteHeader(&i.header))
		_, err := io.WriteString(w, i.content)
		require.NoError(t, err)
	}
	require.NoError(t, w.Flush())
	b.Write(make([]byte, 1024))
	return &b
}

func TestUnpack_BrokenRules(t *testing.T) {
	huge := made(t, file("big", ""))
	// The size in the header alone is enough: 3 GiB in octal.
	raw := huge.Bytes()
	copy(raw[124:136], "30000000000\x00")
	sum := 0
	copy(raw[148:156], "        ")
	for _, c := range raw[:512] {
		sum += int(c)
	}
	copy(raw[148:156], []byte{'0' + byte(sum>>15&7), '0' + byte(sum>>12&7), '0' + byte(sum>>9&7), '0' + byte(sum>>6&7), '0' + byte(sum>>3&7), '0' + byte(sum&7), 0, ' '})

	for name, c := range map[string]struct {
		in   *bytes.Buffer
		rule Rule
	}{
		"path out":              {made(t, file("../a", "x")), PathOutside},
		"path out in the midst": {made(t, file("a/../../b", "x")), PathOutside},
		"folder out":            {made(t, folder("a/../..")), PathOutside},
		"absolute":              {made(t, file("/etc/a", "x")), PathAbsolute},
		"deep":                  {made(t, file(strings.Repeat("a/", 200)+"b", "x")), PathForm},
		"empty part":            {made(t, file("a//b", "x")), PathForm},
		"link out":              {made(t, symlink("a", "../b")), LinkOutside},
		"link out from below":   {made(t, symlink("a/b", "../../c")), LinkOutside},
		"absolute link":         {made(t, symlink("a", "/etc")), LinkOutside},
		"link by a detour":      {made(t, symlink("a", "b/../../c")), LinkOutside},
		"hard link":             {made(t, file("a", "x"), item{tar.Header{Name: "b", Typeflag: tar.TypeLink, Linkname: "a"}, ""}), HardLink},
		"device":                {made(t, item{tar.Header{Name: "a", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3}, ""}), Device},
		"pipe":                  {made(t, item{tar.Header{Name: "a", Typeflag: tar.TypeFifo}, ""}), Device},
		"twice":                 {made(t, file("a", "x"), file("a", "y")), PathTwice},
		"below a link":          {made(t, folder("d"), symlink("a", "d"), file("a/b", "y")), PathTwice},
		"below a file":          {made(t, file("a", "x"), file("a/b", "y")), PathTwice},
		"a link over a folder":  {made(t, file("a/b", "x"), symlink("a", "c")), PathTwice},
		"too large":             {huge, TooLarge},
		"too large together":    {made(t, file("a", strings.Repeat("x", 600)), file("b", strings.Repeat("x", 600))), TooLarge},
		"no archive":            {bytes.NewBufferString(strings.Repeat("no archive ", 100)), Unreadable},
		"cut off":               {bytes.NewBuffer(made(t, file("a", strings.Repeat("x", 900))).Bytes()[:1000]), Unreadable},
	} {
		t.Run(name, func(t *testing.T) {
			above := t.TempDir()
			dir := filepath.Join(above, "in")
			require.NoError(t, os.Mkdir(dir, 0o700))
			err := Unpack(t.Context(), c.in, dir, 1000)
			var broken *Broken
			require.ErrorAs(t, err, &broken)
			require.Equal(t, c.rule, broken.Rule)
			require.ErrorContains(t, err, "rule "+string(c.rule)+": ")
			left, err := os.ReadDir(above)
			require.NoError(t, err)
			require.Len(t, left, 1, "nothing is written beside the folder")
		})
	}
	for _, r := range []Rule{PathOutside, PathAbsolute, PathForm, PathTwice, LinkOutside, HardLink, Device, TooLarge, TooMany, Unreadable} {
		require.NotEmpty(t, why[r])
	}
}

func TestUnpack_PackedFolder_IsTheSame(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(from, "a", "empty"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(from, "a", "run"), []byte("x\x00y"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(from, "plain"), nil, 0o644))
	require.NoError(t, os.Symlink("a/run", filepath.Join(from, "link")))
	var b bytes.Buffer
	require.NoError(t, Pack(&b, from))
	require.NoError(t, Unpack(t.Context(), &b, to, 1000))
	got, err := os.ReadFile(filepath.Join(to, "link"))
	require.NoError(t, err)
	require.Equal(t, "x\x00y", string(got))
	info, err := os.Stat(filepath.Join(to, "a", "run"))
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&0o100)
	info, err = os.Stat(filepath.Join(to, "plain"))
	require.NoError(t, err)
	require.Zero(t, info.Mode()&0o111)
	require.DirExists(t, filepath.Join(to, "a", "empty"))
}

func TestUnpack_OrderOfFolders_DoesNotMatter(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, Unpack(t.Context(), made(t, folder("./"), file("./a/b", "x"), folder("a/"), folder("a")), dir, 1000))
	require.FileExists(t, filepath.Join(dir, "a", "b"))
}

type last struct {
	io.Reader
	err error
}

func (l last) Read(p []byte) (int, error) {
	n, err := l.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		err = l.err
	}
	return n, err
}

// The error of the reader is the answer also when the archive itself was whole, and before a rule.
func TestUnpack_ErrorOfTheReader_ComesBack(t *testing.T) {
	broken := errors.New("another digest")
	require.ErrorIs(t, Unpack(t.Context(), last{made(t, file("a", "x")), broken}, t.TempDir(), 1000), broken)
	require.ErrorIs(t, Unpack(t.Context(), last{strings.NewReader("x"), broken}, t.TempDir(), 1000), broken)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, Unpack(ctx, made(t, file("a", "x")), t.TempDir(), 1000), context.Canceled)
}

func TestCopy_RefusesTheReservedName(t *testing.T) {
	in := made(t, folder("./"), file("linesman", "l"), folder("b"), file("b/lines", "c"), symlink("s", "b/lines"))
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	require.NoError(t, Copy(t.Context(), in, w, "lines"))
	require.NoError(t, w.Close())
	var names []string
	for r := tar.NewReader(&out); ; {
		h, err := r.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		b, err := io.ReadAll(r)
		require.NoError(t, err)
		names = append(names, h.Name+":"+string(b)+h.Linkname)
	}
	require.Equal(t, []string{"./:", "linesman:l", "b:", "b/lines:c", "s:b/lines"}, names)
	var broken *Broken
	require.ErrorAs(t, Copy(t.Context(), bytes.NewReader(bytes.Repeat([]byte("a"), 1024)), tar.NewWriter(io.Discard), "lines"), &broken)
	require.Equal(t, Unreadable, broken.Rule)
	for _, i := range []item{folder("lines/"), folder("./lines"), file("lines", "a"), file("./lines/a", "a"), symlink("lines", "b")} {
		require.ErrorAs(t, Copy(t.Context(), made(t, file("a", "a"), i), tar.NewWriter(io.Discard), "lines"), &broken, i.header.Name)
		require.Equal(t, NameTaken, broken.Rule)
	}
}
