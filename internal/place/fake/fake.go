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

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/result"
)

const (
	marker = "GLEIPNIR_RUN_ID"
	// outputWait is how long the output may stay open once the command and what it started were killed.
	outputWait = 5 * time.Second
)

// Place is the place of the kind fake.
type Place struct {
	// Adapters is a folder with a folder of programs for each image that is an adapter.
	Adapters string
}

type work struct {
	cmd  *exec.Cmd
	run  string
	dir  string
	base *result.Base
	exit place.Exit
	done chan struct{}

	mu     sync.Mutex
	reaped bool
}

// The folders of a run: the one the command works in, its home, and what was there before it.
const (
	workspace = "workspace"
	home      = "home"
	before    = "before"
)

// prepare makes the folders of a run and unpacks its archive.
func prepare(ctx context.Context, job place.Job) (_ string, _ *result.Base, err error) {
	noRoom := errors.New("there is no room for its folder")
	dir, err := os.MkdirTemp("", "gleipnir-")
	if err != nil {
		return "", nil, noRoom
	}
	defer func() {
		if err != nil {
			remove(dir)
		}
	}()
	for _, name := range []string{workspace, home, before} {
		if os.Mkdir(filepath.Join(dir, name), 0o700) != nil {
			return "", nil, noRoom
		}
	}
	if job.Workspace != nil {
		r, err := job.Workspace(ctx)
		if err != nil {
			return "", nil, err
		}
		defer func() { _ = r.Close() }()
		if err := archive.Unpack(ctx, r, filepath.Join(dir, workspace), domain.MostFolder); err != nil {
			return "", nil, err
		}
	}
	base, err := result.Keep(ctx, filepath.Join(dir, workspace), filepath.Join(dir, before))
	if err != nil {
		return "", nil, noRoom
	}
	return dir, base, nil
}

// Start runs the command. It gets nothing of this program's own environment.
func (p Place) Start(ctx context.Context, job place.Job) (place.Work, error) {
	dir, base, err := prepare(ctx, job)
	if err != nil {
		return nil, err
	}
	program, search := job.Command[0], "/usr/local/bin:/usr/bin:/bin"
	if job.Image != domain.ImageStandard && job.Image != "" {
		programs := filepath.Join(p.Adapters, job.Image)
		search = programs + ":" + search
		if own := filepath.Join(programs, program); filepath.Base(program) == program {
			if _, err := os.Stat(own); err == nil {
				program = own
			}
		}
	}
	cmd := exec.Command(program, job.Command[1:]...)
	cmd.Dir = filepath.Join(dir, workspace)
	cmd.Env = []string{"PATH=" + search, "HOME=" + filepath.Join(dir, home), marker + "=" + job.Run}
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
			remove(dir)
			return nil, errors.New("its output cannot be read")
		}
		readers, writers = append(readers, r), append(writers, w)
		*to = w
	}
	err = cmd.Start()
	closeAll(writers)
	if err != nil {
		closeAll(readers)
		remove(dir)
		return nil, reason(job.Command[0], err)
	}
	w := &work{cmd: cmd, run: job.Run, dir: dir, base: base, done: make(chan struct{})}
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

// Collect writes the patch beside the folder of the command first, since its size must be known.
func (w *work) Collect(ctx context.Context, outputs []string, keep func(string, int64, io.ReadSeeker) error) error {
	dir := filepath.Join(w.dir, workspace)
	patch, err := os.Create(filepath.Join(w.dir, "patch"))
	if err != nil {
		return err
	}
	defer func() { _ = patch.Close() }()
	if err := w.base.Patch(ctx, patch, dir, domain.MostFolder); err != nil {
		return err
	}
	size, err := patch.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if _, err := patch.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := keep(domain.PatchPart, size, patch); err != nil {
		return err
	}
	for _, name := range outputs {
		f, size, err := result.Output(dir, name)
		if err != nil {
			return err
		}
		if f == nil {
			continue
		}
		if err := errors.Join(keep(name, size, f), f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func (w *work) Close() {
	<-w.done
	remove(w.dir)
}
