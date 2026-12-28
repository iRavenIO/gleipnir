//go:build fakeplace

package fake

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/place"
)

type said struct {
	mu   sync.Mutex
	text map[string]string
}

func (s *said) write(stream string, b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.text[stream] += string(b)
}

func start(t *testing.T, command ...string) (place.Work, *said) {
	t.Helper()
	s := &said{text: map[string]string{}}
	w, err := Place{}.Start(t.Context(), place.Job{Run: "run_" + t.Name(), Command: command, Output: s.write})
	require.NoError(t, err)
	t.Cleanup(w.Close)
	return w, s
}

func collected(t *testing.T, w place.Work, outputs ...string) (names []string, content map[string]string) {
	t.Helper()
	w.Wait()
	content = map[string]string{}
	require.NoError(t, w.Collect(t.Context(), outputs, func(name string, size int64, r io.ReadSeeker) error {
		b, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Len(t, b, int(size))
		names, content[name] = append(names, name), string(b)
		return nil
	}))
	return names, content
}

func TestFake_AFolderGoesIn_TheChangesComeOut(t *testing.T) {
	from := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(from, "run"), []byte("#!/bin/sh\necho hi > a.txt; echo whole > report; echo x > \"$HOME/own\"\n"), 0o755))
	var tar bytes.Buffer
	require.NoError(t, archive.Pack(&tar, from))
	folder := func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(tar.Bytes())), nil }
	w, err := Place{}.Start(t.Context(), place.Job{Run: "run_a", Command: []string{"./run"}, Workspace: folder, Output: func(string, []byte) {}})
	require.NoError(t, err)
	defer w.Close()
	names, content := collected(t, w, "report", "none")
	require.Equal(t, []string{"patch", "report"}, names)
	require.Equal(t, "whole\n", content["report"])
	require.Equal(t, 2, strings.Count(content["patch"], "diff --git"))
	require.Contains(t, content["patch"], "+++ b/a.txt\n@@ -0,0 +1,1 @@\n+hi\n")
}

func TestFake_BrokenArchive_NamesTheRuleAndLeavesNothing(t *testing.T) {
	above := t.TempDir()
	t.Setenv("TMPDIR", above)
	folder := func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(strings.Repeat("x", 600))), nil
	}
	_, err := Place{}.Start(t.Context(), place.Job{Command: []string{"true"}, Workspace: folder})
	require.ErrorContains(t, err, "the rule unreadable")
	left, err := os.ReadDir(above)
	require.NoError(t, err)
	require.Empty(t, left)
}

func TestFake_OutputAndExit(t *testing.T) {
	t.Setenv("GLEIPNIR_TEST_SECRET", "word")
	w, s := start(t, "sh", "-c", `echo hi; echo no >&2; echo "$GLEIPNIR_TEST_SECRET" > here; cat here; pwd; mkdir d; touch d/x; chmod 500 d; exit 7`)
	require.Equal(t, place.Exit{Status: 7}, w.Wait())
	lines := strings.Split(s.text[place.Out], "\n")
	require.Equal(t, []string{"hi", ""}, lines[:2])
	require.Equal(t, "no\n", s.text[place.Err])
	require.DirExists(t, lines[2])
	w.Kill()
	w.Close()
	require.NoDirExists(t, lines[2])
	require.NoDirExists(t, filepath.Dir(lines[2]))

	w, _ = start(t, "sh", "-c", "kill -TERM $$")
	require.Equal(t, place.Exit{Signal: "terminated"}, w.Wait())
}

func TestFake_WhatCannotStart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	for name, want := range map[string]string{"no-such-program": "there is no program", "./no": "there is no program", file: "may not be run"} {
		_, err := Place{}.Start(t.Context(), place.Job{Command: []string{name}})
		require.ErrorContains(t, err, want)
	}
}

// gone waits until a process is no more. Only the limit of the whole test bounds it.
func gone(pid int) {
	for syscall.Kill(pid, 0) == nil {
		time.Sleep(10 * time.Millisecond)
	}
}

func child(t *testing.T, s *said) int {
	t.Helper()
	for {
		s.mu.Lock()
		text := s.text[place.Out]
		s.mu.Unlock()
		if strings.HasSuffix(text, "\n") {
			pid, err := strconv.Atoi(strings.TrimSpace(text))
			require.NoError(t, err)
			return pid
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFake_NothingIsLeft(t *testing.T) {
	kill, s := start(t, "sh", "-c", "sleep 1000 & echo $!; wait")
	pid := child(t, s)
	kill.Kill()
	kill.Wait()
	gone(pid)

	exits, s := start(t, "sh", "-c", "sleep 1000 & echo $!")
	require.Equal(t, place.Exit{}, exits.Wait())
	gone(child(t, s))

	if runtime.GOOS != "linux" {
		t.Skip("NOT RUN here: a process that leaves the group is found on Linux only")
	}
	leaves, s := start(t, "sh", "-c", "setsid sh -c 'echo $$; exec sleep 1000' & wait")
	pid = child(t, s)
	leaves.Kill()
	leaves.Wait()
	gone(pid)
}
