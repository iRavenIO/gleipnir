// Package result keeps the state of a folder from before a run, the base, and makes the result from the two: the changes
// as a patch, and the named outputs. Nothing may change the folder while a function of this package works on it.
package result

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// ErrTooLarge says that there is more than the limit.
var ErrTooLarge = errors.New("the changes are larger than the limit")

const mostEntries = 1 << 18

type kind int

const (
	aFile kind = iota + 1
	aLink
)

// entry is a file or a link. A folder is none, since a patch does not know it. file is where the content lies.
type entry struct {
	kind         kind
	executable   bool
	size         int64
	file, target string
}

// change is one path that differs. was or now has no kind when it is not there.
type change struct {
	path     string
	was, now entry
}

// there tells whether the folder is still one: the program could put a link in its place.
func there(dir string) error {
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return errors.New("the folder is not there any more")
	}
	return nil
}

// tree reads the files and links below dir by their paths. What is named .git is left out, since a patch cannot hold it.
// So is what is no file, folder or link.
func tree(ctx context.Context, dir string) (map[string]entry, error) {
	if err := there(dir); err != nil {
		return nil, err
	}
	out := map[string]entry{}
	n := 0
	err := filepath.WalkDir(dir, func(at string, d fs.DirEntry, err error) error {
		if err = errors.Join(err, ctx.Err()); err != nil {
			return err
		}
		if n++; n > mostEntries {
			return ErrTooLarge
		}
		if at != dir && strings.EqualFold(d.Name(), ".git") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			// The program may have closed it, which a patch cannot say.
			if info.Mode()&0o700 != 0o700 {
				return os.Chmod(at, 0o700)
			}
			return nil
		}
		name, err := filepath.Rel(dir, at)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(at)
			if err != nil {
				return err
			}
			out[name] = entry{kind: aLink, target: target}
		case info.Mode().IsRegular():
			out[name] = entry{kind: aFile, executable: info.Mode()&0o100 != 0, size: info.Size(), file: at}
			if info.Mode()&0o400 == 0 {
				return os.Chmod(at, info.Mode().Perm()|0o400)
			}
		}
		return nil
	})
	return out, err
}

// Base is what a folder held before the run.
type Base struct{ was map[string]entry }

// Keep copies the files of the folder dir into the empty folder to, under numbers.
func Keep(ctx context.Context, dir, to string) (*Base, error) {
	was, err := tree(ctx, dir)
	if err != nil {
		return nil, err
	}
	n := 0
	for name, e := range was {
		if e.kind != aFile {
			continue
		}
		kept := filepath.Join(to, strconv.Itoa(n))
		n++
		if err := copyFile(ctx, e.file, kept); err != nil {
			return nil, err
		}
		e.file = kept
		was[name] = e
	}
	return &Base{was}, nil
}

func copyFile(ctx context.Context, from, to string) error {
	r, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	w, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(w, file{ctx, r})
	return errors.Join(err, w.Close())
}

// Patch writes what differs between the base and the folder dir in the format of `git diff --binary`. Neither the changed
// files nor the patch may have more bytes than most. The files count before they are read: one with holes can be huge.
func (b *Base) Patch(ctx context.Context, w io.Writer, dir string, most int64) error {
	now, err := tree(ctx, dir)
	if err != nil {
		return err
	}
	var changes []change
	left := most
	for path, e := range now {
		was := b.was[path]
		same, err := equal(ctx, was, e)
		if err != nil {
			return err
		}
		if !same.all {
			if same.content {
				e.file = was.file // only the mode differs
			} else if left -= e.size; left < 0 {
				return ErrTooLarge
			}
			changes = append(changes, change{path, was, e})
		}
	}
	for path, e := range b.was {
		if now[path].kind == 0 {
			changes = append(changes, change{path: path, was: e})
		}
	}
	slices.SortFunc(changes, func(a, b change) int { return strings.Compare(a.path, b.path) })
	return writePatch(ctx, w, changes, most)
}

type sameness struct{ content, all bool }

func equal(ctx context.Context, a, b entry) (sameness, error) {
	if a.kind != b.kind {
		return sameness{}, nil
	}
	if a.kind == aLink {
		return sameness{a.target == b.target, a.target == b.target}, nil
	}
	if a.size != b.size {
		return sameness{}, nil
	}
	content, err := equalFiles(ctx, a.file, b.file)
	return sameness{content, content && a.executable == b.executable}, err
}

func equalFiles(ctx context.Context, a, b string) (bool, error) {
	x, err := os.Open(a)
	if err != nil {
		return false, err
	}
	defer func() { _ = x.Close() }()
	y, err := os.Open(b)
	if err != nil {
		return false, err
	}
	defer func() { _ = y.Close() }()
	p, q := make([]byte, 64<<10), make([]byte, 64<<10)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n, errX := io.ReadFull(x, p)
		m, errY := io.ReadFull(y, q)
		if !bytes.Equal(p[:n], q[:m]) {
			return false, nil
		}
		if errX != nil || errY != nil {
			if ended(errX) && ended(errY) {
				return true, nil
			}
			return false, errors.Join(errX, errY)
		}
	}
}

func ended(err error) bool { return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) }

// Output opens a named output of the folder dir. It gives nil when there is no such file: a link or a folder is none, and
// no part of the path is a link.
func Output(dir, name string) (*os.File, int64, error) {
	if err := there(dir); err != nil {
		return nil, 0, err
	}
	parts := strings.Split(name, "/")
	at := dir
	for i, p := range parts {
		at = filepath.Join(at, p)
		info, err := os.Lstat(at)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, 0, nil
		}
		if err != nil {
			return nil, 0, err
		}
		if last := i == len(parts)-1; !last && !info.IsDir() || last && !info.Mode().IsRegular() {
			return nil, 0, nil
		}
		if info.Mode()&0o400 == 0 || info.IsDir() && info.Mode()&0o100 == 0 {
			if err := os.Chmod(at, info.Mode().Perm()|0o500); err != nil {
				return nil, 0, err
			}
		}
		if i == len(parts)-1 {
			f, err := os.Open(at)
			return f, info.Size(), err
		}
	}
	return nil, 0, nil
}
