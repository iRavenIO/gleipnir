// Package archive unpacks the folder that a caller sent, and packs one. The archive that comes in is hostile. Its rules are
// those of go/keeper/archive in github.com/iRavenIO/aviary.
package archive

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/iRavenIO/aviary/go/link"
)

// Rule is the name of a rule that an archive can break.
type Rule string

// The rules.
const (
	PathOutside  Rule = "path_outside"
	PathAbsolute Rule = "path_absolute"
	PathForm     Rule = "path_form"
	PathTwice    Rule = "path_twice"
	LinkOutside  Rule = "link_outside"
	HardLink     Rule = "hard_link"
	Device       Rule = "device"
	NameTaken    Rule = "name_taken"
	TooLarge     Rule = "too_large"
	TooMany      Rule = "too_many"
	Unreadable   Rule = "unreadable"
)

var why = map[Rule]string{
	PathOutside:  "a path leads out of the folder",
	PathAbsolute: "a path is absolute",
	PathForm:     "a path is too long, too deep or not plain text",
	PathTwice:    "a path comes twice, or lies below a file or a link",
	LinkOutside:  "a link can lead out of the folder",
	HardLink:     "it holds a hard link",
	Device:       "it holds something that is no file, folder or link",
	NameTaken:    "it has lines at its top, a name that a set needs for itself; give it another name and send the folder in a new set",
	TooLarge:     "its files are larger than the limit",
	TooMany:      "it holds too many files or names",
	Unreadable:   "it cannot be read as a tar archive",
}

// Broken says which rule an archive breaks. It names no path, since a path is the caller's text.
type Broken struct{ Rule Rule }

func (b *Broken) Error() string {
	return fmt.Sprintf("the folder was refused by the rule %s: %s", b.Rule, why[b.Rule])
}

const (
	mostEntries = link.MaxFileEntries
	mostNames   = link.MaxFileNames
)

// source keeps the error of the reader below apart from what the tar reader says.
type source struct {
	ctx context.Context
	r   io.Reader
	err error
}

func (s *source) Read(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		s.err = err
		return 0, err
	}
	n, err := s.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		s.err = err
	}
	return n, err
}

// Unpack writes the files of an archive into the empty folder dir, at most this many bytes. It reads r to its end. An
// archive that breaks a rule gives a *Broken, and an error of r comes back as it is. What was written until then stays.
func Unpack(ctx context.Context, r io.Reader, dir string, most int64) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.New("the folder cannot be opened")
	}
	defer func() { _ = root.Close() }()
	from := &source{ctx: ctx, r: r}
	u := unpacker{root: root, in: tar.NewReader(from), folders: map[string]bool{}, left: most}
	err = u.all()
	if err == nil {
		// To the end, so that r can compare the digest of the whole.
		_, err = io.Copy(io.Discard, from)
	}
	if from.err != nil {
		return from.err
	}
	return err
}

type unpacker struct {
	root *os.Root
	in   *tar.Reader
	// folders holds every path that is there, and whether it is a folder.
	folders     map[string]bool
	left, names int64
}

func (u *unpacker) all() error {
	for n := 0; ; n++ {
		h, err := u.in.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return &Broken{Unreadable}
		}
		u.names += int64(len(h.Name) + len(h.Linkname))
		if n >= mostEntries || u.names > mostNames {
			return &Broken{TooMany}
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue // of git archive: a comment
		}
		if err := u.one(h); err != nil {
			return err
		}
	}
}

func (u *unpacker) one(h *tar.Header) error {
	name := strings.TrimSuffix(strings.TrimPrefix(h.Name, "./"), "/")
	if h.Typeflag == tar.TypeDir && (name == "" || name == ".") {
		return nil // the folder itself
	}
	switch {
	case strings.HasPrefix(name, "/"):
		return &Broken{PathAbsolute}
	case slices.Contains(strings.Split(name, "/"), ".."):
		return &Broken{PathOutside}
	case !link.ValidPath(name):
		return &Broken{PathForm}
	}
	switch h.Typeflag {
	case tar.TypeDir:
		return u.place(name, true)
	case tar.TypeReg:
		if h.Size > u.left {
			return &Broken{TooLarge}
		}
		u.left -= h.Size
		if err := u.place(name, false); err != nil {
			return err
		}
		return u.file(name, h)
	case tar.TypeSymlink:
		if !link.ValidTarget(name, h.Linkname) {
			return &Broken{LinkOutside}
		}
		if err := u.place(name, false); err != nil {
			return err
		}
		return disk(u.root.Symlink(h.Linkname, name))
	case tar.TypeLink:
		return &Broken{HardLink}
	}
	return &Broken{Device}
}

// place takes a path, once, and makes the folders above it. A folder can come after what is in it, and more than once.
func (u *unpacker) place(name string, folder bool) error {
	for i := range name {
		if name[i] != '/' {
			continue
		}
		if is, there := u.folders[name[:i]]; there && !is {
			return &Broken{PathTwice}
		}
		u.folders[name[:i]] = true
	}
	if is, there := u.folders[name]; there && (!is || !folder) {
		return &Broken{PathTwice}
	}
	u.folders[name] = folder
	if !folder {
		name = path.Dir(name)
	}
	return disk(u.root.MkdirAll(name, 0o755))
}

func (u *unpacker) file(name string, h *tar.Header) error {
	mode := fs.FileMode(0o644)
	if h.Mode&0o100 != 0 {
		mode = 0o755
	}
	f, err := u.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return disk(err)
	}
	_, err = io.Copy(f, u.in)
	return disk(errors.Join(err, f.Close()))
}

// disk leaves the names of this machine's folders out. An error that is not of the disk is one of the archive.
func disk(err error) error {
	var of *fs.PathError
	var ofLink *os.LinkError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &of), errors.As(err, &ofLink):
		return errors.New("there is no room for the folder, or the system refused a file of it")
	}
	return &Broken{Unreadable}
}

// Copy copies the files, folders and links of an archive to out, and refuses one that has the name taken at its top. It checks nothing
// else: that is for Unpack, which reads out. It reads r to its end, and an error of r comes back as it is.
func Copy(ctx context.Context, r io.Reader, out *tar.Writer, taken string) error {
	from := &source{ctx: ctx, r: r}
	err := copyAll(tar.NewReader(from), out, taken)
	if err == nil {
		_, err = io.Copy(io.Discard, from)
	}
	if from.err != nil {
		return from.err
	}
	return err
}

func copyAll(in *tar.Reader, out *tar.Writer, taken string) error {
	for {
		h, err := in.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return &Broken{Unreadable}
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		if name := strings.TrimPrefix(h.Name, "./"); name == taken || strings.HasPrefix(name, taken+"/") {
			return &Broken{NameTaken}
		}
		if err := out.WriteHeader(&tar.Header{Typeflag: h.Typeflag, Name: h.Name, Linkname: h.Linkname, Mode: h.Mode, Size: h.Size}); err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			return err
		}
	}
}

// Pack writes the files, folders and links of dir as a tar archive.
func Pack(w io.Writer, dir string) error {
	out := tar.NewWriter(w)
	err := filepath.WalkDir(dir, func(at string, d fs.DirEntry, err error) error {
		if err != nil || at == dir {
			return err
		}
		name, err := filepath.Rel(dir, at)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		h := &tar.Header{Name: filepath.ToSlash(name), Mode: 0o644, Typeflag: tar.TypeReg, Size: info.Size()}
		switch {
		case d.IsDir():
			h.Typeflag, h.Mode, h.Size = tar.TypeDir, 0o755, 0
			h.Name += "/"
		case info.Mode()&fs.ModeSymlink != 0:
			h.Typeflag, h.Mode, h.Size = tar.TypeSymlink, 0o777, 0
			if h.Linkname, err = os.Readlink(at); err != nil {
				return err
			}
		case !info.Mode().IsRegular():
			return nil
		case info.Mode()&0o100 != 0:
			h.Mode = 0o755
		}
		if err := out.WriteHeader(h); err != nil || h.Typeflag != tar.TypeReg {
			return err
		}
		f, err := os.Open(at)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, f)
		return errors.Join(err, f.Close())
	})
	return errors.Join(err, out.Close())
}
