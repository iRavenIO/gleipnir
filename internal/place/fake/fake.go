//go:build fakeplace

// Package fake is a place for tests: it runs a command as a process in a new temporary folder. It closes nothing in.
package fake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/iRavenIO/gleipnir/internal/place"
)

const (
	marker = "GLEIPNIR_RUN_ID"
	// outputWait is how long the output may stay open once the command and what it started were killed.
	outputWait = 5 * time.Second
)

// Place is the place of the kind fake.
type Place struct{}

type work struct {
	cmd  *exec.Cmd
	run  string
	exit place.Exit
	done chan struct{}

	mu     sync.Mutex
	reaped bool
}

// Start runs the command. It gets nothing of this program's own environment.
func (Place) Start(_ context.Context, job place.Job) (place.Work, error) {
	dir, err := os.MkdirTemp("", "gleipnir-")
	if err != nil {
		return nil, errors.New("there is no room for its folder")
	}
	cmd := exec.Command(job.Command[0], job.Command[1:]...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=" + dir, marker + "=" + job.Run}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var readers, writers []*os.File
	closeAll := func(files []*os.File) {
		for _, f := range files {
			_ = f.Close()
		}
	}
	for _, to := range []*io.Writer{&cmd.Stdout, &cmd.Stderr} {
		r, w, err := os.Pipe()
		if err != nil {
			closeAll(append(readers, writers...))
			_ = os.RemoveAll(dir)
			return nil, errors.New("its output cannot be read")
		}
		readers, writers = append(readers, r), append(writers, w)
		*to = w
	}
	err = cmd.Start()
	closeAll(writers)
	if err != nil {
		closeAll(readers)
		_ = os.RemoveAll(dir)
		return nil, reason(job.Command[0], err)
	}
	w := &work{cmd: cmd, run: job.Run, done: make(chan struct{})}
	var reading sync.WaitGroup
	for i, stream := range []string{place.Out, place.Err} {
		reading.Go(func() { read(readers[i], stream, job.Output) })
	}
	go func() {
		defer close(w.done)
		_ = cmd.Wait()
		w.mu.Lock()
		w.reaped = true
		w.mu.Unlock()
		if s, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && s.Signaled() {
			w.exit.Signal = s.Signal().String()
		} else {
			w.exit.Status = cmd.ProcessState.ExitCode()
		}
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		killMarked(marker + "=" + job.Run)
		late := time.AfterFunc(outputWait, func() { closeAll(readers) })
		reading.Wait()
		late.Stop()
		closeAll(readers)
		remove(dir)
	}()
	return w, nil
}

// remove takes a folder away, also where the command left folders that may not be written to.
func remove(dir string) {
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	_ = os.RemoveAll(dir)
}

func read(r io.Reader, stream string, output func(string, []byte)) {
	b := make([]byte, 32<<10)
	for {
		n, err := r.Read(b)
		if n > 0 {
			output(stream, b[:n])
		}
		if err != nil {
			return
		}
	}
}

// reason leaves the names of this machine's folders out.
func reason(name string, err error) error {
	switch {
	case errors.Is(err, exec.ErrNotFound), errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("there is no program %q", name)
	case errors.Is(err, os.ErrPermission):
		return fmt.Errorf("%q may not be run", name)
	}
	var number syscall.Errno
	if errors.As(err, &number) {
		return errors.New(number.Error())
	}
	return errors.New("the system refused it")
}

func (w *work) Kill() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.reaped {
		_ = syscall.Kill(-w.cmd.Process.Pid, syscall.SIGKILL)
	}
}

func (w *work) Wait() place.Exit {
	<-w.done
	return w.exit
}
