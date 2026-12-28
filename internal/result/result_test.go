package result

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

type tryout struct {
	t                *testing.T
	dir, copy, files string
}

func begin(t *testing.T) *tryout {
	t.Helper()
	above := t.TempDir()
	b := &tryout{t, filepath.Join(above, "now"), filepath.Join(above, "copy"), filepath.Join(above, "files")}
	for _, d := range []string{b.dir, b.copy, b.files} {
		require.NoError(t, os.Mkdir(d, 0o755))
	}
	return b
}

// both writes a file into the folder and into the copy that the patch is tried on.
func (b *tryout) both(name, content string, mode os.FileMode) {
	b.t.Helper()
	for _, d := range []string{b.dir, b.copy} {
		put(b.t, d, name, content, mode)
	}
}

func put(t *testing.T, dir, name, content string, mode os.FileMode) {
	t.Helper()
	at := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(at), 0o755))
	require.NoError(t, os.WriteFile(at, []byte(content), mode))
	require.NoError(t, os.Chmod(at, mode))
}

func (b *tryout) keep() *Base {
	b.t.Helper()
	base, err := Keep(b.t.Context(), b.dir, b.files)
	require.NoError(b.t, err)
	return base
}

func (b *tryout) patch(base *Base) string {
	b.t.Helper()
	var out bytes.Buffer
	require.NoError(b.t, base.Patch(b.t.Context(), &out, b.dir, 1<<30))
	return out.String()
}

func git(t *testing.T, dir, in string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Stdin = dir, strings.NewReader(in)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s\n%s", out, in)
}

// state is every file and link of a folder in one form that can be compared.
func state(t *testing.T, dir string) map[string]string {
	t.Helper()
	list, err := tree(t.Context(), dir)
	require.NoError(t, err)
	out := map[string]string{}
	for name, e := range list {
		if e.kind == aLink {
			out[name] = "-> " + e.target
			continue
		}
		b, err := os.ReadFile(e.file)
		require.NoError(t, err)
		sum := sha256.Sum256(b)
		out[name] = string(sum[:])
		if e.executable {
			out[name] += "x"
		}
	}
	return out
}

func TestPatch_AppliedByGit_GivesTheFolder(t *testing.T) {
	b := begin(t)
	long := strings.Repeat("line\n", 50)
	noise := make([]byte, 5000)
	for i := range noise {
		noise[i] = byte(i * i >> 3)
	}
	b.both("text", "one\n"+long+"two\n"+long+"three", 0o644)
	b.both("same", "same", 0o644)
	b.both("binary", "a\x00b", 0o644)
	b.both("binary gone", "a\x00b", 0o644)
	b.both("deleted", "bye\n", 0o644)
	b.both("mode", "#!/bin/sh\n", 0o644)
	b.both("mode and text", "old\n", 0o755)
	b.both("emptied", "x\n", 0o644)
	b.both("folder/becomes a file", "x\n", 0o644)
	b.both("becomes a link", "x\n", 0o644)
	b.both("schön", "x\n", 0o644)
	base := b.keep()

	put(t, b.dir, "text", "one\n"+long+"2\n"+long+"three\n", 0o644)
	put(t, b.dir, "binary", string(noise), 0o644)
	put(t, b.dir, "new binary", string(noise), 0o755)
	put(t, b.dir, "new/deep/text", "hi\n", 0o644)
	put(t, b.dir, "new empty", "", 0o644)
	put(t, b.dir, "mode", "#!/bin/sh\n", 0o755)
	put(t, b.dir, "mode and text", "new\n", 0o644)
	put(t, b.dir, "emptied", "", 0o644)
	put(t, b.dir, "schön", "y\n", 0o644)
	for _, name := range []string{"deleted", "binary gone", "folder/becomes a file", "folder", "becomes a link"} {
		require.NoError(t, os.Remove(filepath.Join(b.dir, name)))
	}
	put(t, b.dir, "folder", "now a file\n", 0o644)
	require.NoError(t, os.Symlink("text", filepath.Join(b.dir, "becomes a link")))

	patch := b.patch(base)
	require.NotContains(t, patch, "same")
	git(t, b.copy, "", "init", "-q")
	git(t, b.copy, patch, "apply", "-")
	require.Equal(t, state(t, b.dir), state(t, b.copy))
}

func TestPatch_NothingChanged_IsEmpty(t *testing.T) {
	b := begin(t)
	b.both("a", "x", 0o644)
	require.Empty(t, b.patch(b.keep()))
}

func TestPatch_LeavesOutGitAndWhatIsNoFile(t *testing.T) {
	b := begin(t)
	b.both(".git/config", "old", 0o644)
	base := b.keep()
	put(t, b.dir, ".git/config", "new", 0o644)
	put(t, b.dir, "sub/.GIT/hooks/x", "new", 0o755)
	require.NoError(t, syscall.Mkfifo(filepath.Join(b.dir, "pipe"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(b.dir, "empty"), 0o755))
	require.Empty(t, b.patch(base))
}

func TestPatch_ClosedFilesAndFolders_AreRead(t *testing.T) {
	b := begin(t)
	base := b.keep()
	put(t, b.dir, "closed/file", "secret\n", 0o000)
	require.NoError(t, os.Chmod(filepath.Join(b.dir, "closed"), 0o000))
	require.Contains(t, b.patch(base), "+secret")
}

func TestPatch_OverTheLimit(t *testing.T) {
	b := begin(t)
	base := b.keep()
	put(t, b.dir, "a", strings.Repeat("x\n", 1000), 0o644)
	require.ErrorIs(t, base.Patch(t.Context(), io.Discard, b.dir, 500), ErrTooLarge)
}

// A file with holes takes no room, so it is refused by its size before it is read.
func TestPatch_HugeFileWithHoles_IsNotRead(t *testing.T) {
	b := begin(t)
	base := b.keep()
	put(t, b.dir, "huge", "", 0o644)
	require.NoError(t, os.Truncate(filepath.Join(b.dir, "huge"), 60<<30))
	require.ErrorIs(t, base.Patch(t.Context(), io.Discard, b.dir, 2<<30), ErrTooLarge)
}

// stops ends its context with the first read of what follows.
type stops struct {
	cancel context.CancelFunc
	n      int
}

func (s *stops) Write(p []byte) (int, error) { s.cancel(); s.n += len(p); return len(p), nil }

func TestFile_ReadsEndWithTheContext(t *testing.T) {
	name := filepath.Join(t.TempDir(), "a")
	require.NoError(t, os.WriteFile(name, make([]byte, 1<<20), 0o600))
	f, err := os.Open(name)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	to := &stops{cancel: cancel}
	_, err = io.Copy(to, file{ctx, f})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, to.n, 1<<20)
	_, err = Keep(ctx, t.TempDir(), t.TempDir())
	require.ErrorIs(t, err, context.Canceled)
}

func TestPatch_LinkInPlaceOfTheFolder_IsNotFollowed(t *testing.T) {
	b := begin(t)
	base := b.keep()
	put(t, b.copy, "other", "x", 0o644)
	require.NoError(t, os.Remove(b.dir))
	require.NoError(t, os.Symlink(b.copy, b.dir))
	require.Error(t, base.Patch(t.Context(), io.Discard, b.dir, 500))
	_, _, err := Output(b.dir, "other")
	require.Error(t, err)
}

func TestOutput(t *testing.T) {
	b := begin(t)
	put(t, b.dir, "a/report", "whole", 0o000)
	put(t, b.copy, "outside", "x", 0o644)
	require.NoError(t, os.Symlink("a/report", filepath.Join(b.dir, "link")))
	require.NoError(t, os.Symlink(b.copy, filepath.Join(b.dir, "way")))
	for _, name := range []string{"none", "a", "a/none", "a/report/none", "link", "way/outside"} {
		f, _, err := Output(b.dir, name)
		require.NoError(t, err, name)
		require.Nil(t, f, name)
	}
	f, size, err := Output(b.dir, "a/report")
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "whole", string(got))
	require.EqualValues(t, 5, size)
}
