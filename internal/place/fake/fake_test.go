//go:build fakeplace

package fake

import (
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
	return w, s
}

func TestFake_OutputAndExit(t *testing.T) {
	t.Setenv("GLEIPNIR_TEST_SECRET", "word")
	w, s := start(t, "sh", "-c", `echo hi; echo no >&2; echo "$GLEIPNIR_TEST_SECRET" > here; cat here; pwd; mkdir d; touch d/x; chmod 500 d; exit 7`)
	require.Equal(t, place.Exit{Status: 7}, w.Wait())
	lines := strings.Split(s.text[place.Out], "\n")
	require.Equal(t, []string{"hi", ""}, lines[:2])
	require.Equal(t, "no\n", s.text[place.Err])
	require.NoDirExists(t, lines[2])
	w.Kill()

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
