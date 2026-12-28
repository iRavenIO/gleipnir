package result

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1" //nolint:gosec // the name that git gives a file, which decides nothing here
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// This file comes from guest/linux/internal/podfiles in github.com/iRavenIO/aviary, whose package cannot be imported.
//
// The patch is written here and not by git, since a git program would read what the program of the run wrote:
// its attributes, its configuration, its .git folder. The form is that of "git diff --binary --full-index
// --no-renames". A binary file comes with its new content only, so the patch cannot be applied in reverse.

const (
	// A larger file, or one with more lines, goes as a binary one.
	mostText  = 8 << 20
	mostLines = 200_000
	// mostEdits is how many lines may differ in one file before the changed part goes as a whole.
	mostEdits = 1000
	around    = 3 // unchanged lines beside a change
)

// patcher writes the patch of one folder. ctx ends when nobody waits for the patch any more.
type patcher struct {
	ctx context.Context
	w   io.Writer
}

// limited stops at a number of bytes.
type limited struct {
	w    io.Writer
	left int64
}

func (l *limited) Write(p []byte) (int, error) {
	if int64(len(p)) > l.left {
		return 0, ErrTooLarge
	}
	n, err := l.w.Write(p)
	l.left -= int64(n)
	return n, err
}

func writePatch(ctx context.Context, to io.Writer, changes []change, most int64) error {
	w := bufio.NewWriter(&limited{w: to, left: most})
	p := patcher{ctx, w}
	var err error
	// What goes away comes first, so that a folder can take the place of a file and the other way round.
	for _, gone := range []bool{true, false} {
		for _, c := range changes {
			if err = errors.Join(err, ctx.Err()); err != nil {
				break
			}
			was, now, path := side(c.was), side(c.now), c.path
			if was.mode != "" && now.mode != "" && (was.mode == linkMode) != (now.mode == linkMode) {
				// Another kind of thing is there: the old one goes, and the new one comes.
				err = errors.Join(err, p.one(gone, path, was, part{}), p.one(gone, path, part{}, now))
				continue
			}
			err = p.one(gone, path, was, now)
		}
		if err != nil {
			break
		}
	}
	return errors.Join(err, w.Flush())
}

const linkMode = "120000"

// part is one side of a patch. mode is empty when nothing that git knows is there: a folder is not.
type part struct {
	mode, file, text string // the content is in file, or it is text
}

func side(e entry) part {
	switch {
	case e.kind == aLink:
		return part{mode: linkMode, text: e.target}
	case e.kind == aFile && e.executable:
		return part{mode: "100755", file: e.file}
	case e.kind == aFile:
		return part{mode: "100644", file: e.file}
	}
	return part{}
}

func (p part) open(ctx context.Context) (io.ReadCloser, int64, error) {
	if p.file == "" {
		return io.NopCloser(strings.NewReader(p.text)), int64(len(p.text)), nil
	}
	f, err := os.Open(p.file)
	if err != nil {
		return nil, 0, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return file{ctx, f}, fi.Size(), nil
}

// file is an open file whose reads end with ctx.
type file struct {
	ctx context.Context
	*os.File
}

func (f file) Read(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.File.Read(p)
}

// WriteTo keeps io.Copy from reading past Read.
func (f file) WriteTo(w io.Writer) (int64, error) { return io.Copy(w, struct{ io.Reader }{f}) }

// name gives the hash by which git knows the content.
func (p part) name(ctx context.Context) (string, error) {
	h := sha1.New() //nolint:gosec // as above
	if p.mode == "" {
		return strings.Repeat("0", 2*h.Size()), nil
	}
	r, size, err := p.open(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	_, _ = fmt.Fprintf(h, "blob %d\x00", size)
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// lines gives the content in lines, each with its end. ok is false when it is not text or too much.
func (p part) lines(ctx context.Context) (all []string, ok bool, err error) {
	if p.mode == "" {
		return nil, true, nil
	}
	r, size, err := p.open(ctx)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = r.Close() }()
	if size > mostText {
		return nil, false, nil
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, false, err
	}
	if bytes.IndexByte(b, 0) >= 0 || bytes.Count(b, []byte("\n")) >= mostLines {
		return nil, false, nil
	}
	return slices.Collect(strings.Lines(string(b))), true, nil
}

// one writes the patch of one path, if it belongs to this round: gone is the round of what goes away.
func (p patcher) one(gone bool, path string, was, now part) error {
	if was.mode == "" && now.mode == "" || gone != (now.mode == "") {
		return nil
	}
	w := p.w
	old, err := was.name(p.ctx)
	if err != nil {
		return err
	}
	new, err := now.name(p.ctx)
	if err != nil {
		return err
	}
	from, to := quote("a/"+path), quote("b/"+path)
	head := "diff --git " + from + " " + to + "\n"
	switch {
	case was.mode == "":
		head += "new file mode " + now.mode + "\n"
	case now.mode == "":
		head += "deleted file mode " + was.mode + "\n"
	case was.mode != now.mode:
		head += "old mode " + was.mode + "\nnew mode " + now.mode + "\n"
	}
	// Not by the names: a program can make two files with one name in SHA-1.
	differs := was.mode == "" || now.mode == "" || was.file != now.file || was.text != now.text
	if differs {
		head += "index " + old + ".." + new
		if was.mode == now.mode {
			head += " " + now.mode
		}
		head += "\n"
	}
	if _, err := io.WriteString(w, head); err != nil || !differs {
		return err
	}
	a, textA, err := was.lines(p.ctx)
	if err != nil {
		return err
	}
	b, textB, err := now.lines(p.ctx)
	if err != nil {
		return err
	}
	if !textA || !textB {
		return binary(p.ctx, w, now)
	}
	if len(a)+len(b) == 0 {
		return nil // an empty file comes or goes
	}
	// A name with a space gets a tab after it, or a reader could take a part of it for a date.
	mark := func(name string, there bool) string {
		if !there {
			return "/dev/null"
		}
		if strings.Contains(name, " ") && !strings.HasPrefix(name, `"`) {
			return name + "\t"
		}
		return name
	}
	if _, err := fmt.Fprintf(w, "--- %s\n+++ %s\n", mark(from, was.mode != ""), mark(to, now.mode != "")); err != nil {
		return err
	}
	return hunks(p.ctx, w, a, b)
}

// quote writes a path as git does.
func quote(s string) string {
	plain := true
	var b strings.Builder
	b.WriteByte('"')
	for i := range len(s) {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
			plain = false
		case c < ' ' || c >= 0x7f:
			fmt.Fprintf(&b, "\\%03o", c)
			plain = false
		default:
			b.WriteByte(c)
		}
	}
	if plain {
		return s
	}
	return b.String() + `"`
}

const digits85 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~"

// lines85 writes bytes in git's form: up to 52 in a line, whose first character is their number.
type lines85 struct {
	w    io.Writer
	have []byte
}

func (l *lines85) Write(p []byte) (int, error) {
	l.have = append(l.have, p...)
	for len(l.have) >= 52 {
		if err := l.line(l.have[:52]); err != nil {
			return 0, err
		}
		l.have = append(l.have[:0], l.have[52:]...)
	}
	return len(p), nil
}

func (l *lines85) line(p []byte) error {
	out := make([]byte, 0, 70)
	if len(p) <= 26 {
		out = append(out, byte('A'+len(p)-1))
	} else {
		out = append(out, byte('a'+len(p)-27))
	}
	for i := 0; i < len(p); i += 4 {
		var four [4]byte
		copy(four[:], p[i:])
		v := uint32(four[0])<<24 | uint32(four[1])<<16 | uint32(four[2])<<8 | uint32(four[3])
		var five [5]byte
		for k := 4; k >= 0; k-- {
			five[k] = digits85[v%85]
			v /= 85
		}
		out = append(out, five[:]...)
	}
	_, err := l.w.Write(append(out, '\n'))
	return err
}

func binary(ctx context.Context, w io.Writer, now part) error {
	r, size, err := now.open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	if _, err := fmt.Fprintf(w, "GIT binary patch\nliteral %d\n", size); err != nil {
		return err
	}
	l := &lines85{w: w}
	z := zlib.NewWriter(l)
	if _, err := io.Copy(z, r); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	if len(l.have) > 0 {
		if err := l.line(l.have); err != nil {
			return err
		}
	}
	_, err = io.WriteString(w, "\n")
	return err
}

// edit is a run of lines that differ: a[aFrom:aTo] becomes b[bFrom:bTo].
type edit struct{ aFrom, aTo, bFrom, bTo int }

func hunks(ctx context.Context, w io.Writer, a, b []string) error {
	edits := compare(ctx, a, b)
	for len(edits) > 0 {
		n := 1
		for n < len(edits) && edits[n].aFrom-edits[n-1].aTo <= 2*around {
			n++
		}
		if err := hunk(w, a, b, edits[:n]); err != nil {
			return err
		}
		edits = edits[n:]
	}
	return nil
}

func hunk(w io.Writer, a, b []string, edits []edit) error {
	first, last := edits[0], edits[len(edits)-1]
	before := min(around, first.aFrom)
	after := min(around, len(a)-last.aTo)
	aFrom, aTo := first.aFrom-before, last.aTo+after
	bFrom, bTo := first.bFrom-before, last.bTo+after
	where := func(from, to int) string {
		if to == from {
			return fmt.Sprintf("%d,0", from) // the line before it
		}
		return fmt.Sprintf("%d,%d", from+1, to-from)
	}
	if _, err := fmt.Fprintf(w, "@@ -%s +%s @@\n", where(aFrom, aTo), where(bFrom, bTo)); err != nil {
		return err
	}
	write := func(mark string, lines []string) error {
		for _, l := range lines {
			if !strings.HasSuffix(l, "\n") {
				l += "\n\\ No newline at end of file\n"
			}
			if _, err := io.WriteString(w, mark+l); err != nil {
				return err
			}
		}
		return nil
	}
	at := aFrom
	for _, e := range edits {
		if err := errors.Join(write(" ", a[at:e.aFrom]), write("-", a[e.aFrom:e.aTo]), write("+", b[e.bFrom:e.bTo])); err != nil {
			return err
		}
		at = e.aTo
	}
	return write(" ", a[at:aTo])
}

// compare finds what differs, with Myers' method. When more than mostEdits lines do, everything between the
// first and the last difference is one edit: a longer patch, and as right.
func compare(ctx context.Context, a, b []string) []edit {
	start := 0
	for start < len(a) && start < len(b) && a[start] == b[start] {
		start++
	}
	endA, endB := len(a), len(b)
	for endA > start && endB > start && a[endA-1] == b[endB-1] {
		endA, endB = endA-1, endB-1
	}
	x, y := a[start:endA], b[start:endB]
	if len(x)+len(y) == 0 {
		return nil
	}
	whole := []edit{{start, endA, start, endB}}
	if len(x) == 0 || len(y) == 0 {
		return whole
	}
	// far[d][k+d] is how far in x a path with d edits comes on the diagonal k.
	var far [][]int32
	get := func(d, k int) int {
		if d < 0 || k < -d || k > d {
			return -1
		}
		return int(far[d][k+d])
	}
	for d := 0; ; d++ {
		if d > mostEdits || ctx.Err() != nil {
			return whole
		}
		far = append(far, make([]int32, 2*d+1))
		for k := -d; k <= d; k += 2 {
			i := max(get(d-1, k-1)+1, get(d-1, k+1)) // one line of x less, or one of y more
			if d == 0 {
				i = 0
			}
			j := i - k
			for i < len(x) && j >= 0 && j < len(y) && x[i] == y[j] {
				i, j = i+1, j+1
			}
			far[d][k+d] = int32(i) //nolint:gosec // at most mostLines
			if i >= len(x) && j >= len(y) {
				return backwards(get, d, k, start)
			}
		}
	}
}

// backwards goes from the end of the best path to its start and joins edits that touch.
func backwards(get func(d, k int) int, d, k, start int) []edit {
	var all []edit
	for ; d > 0; d-- {
		less, more := get(d-1, k-1)+1, get(d-1, k+1)
		var e edit
		if less > more { // a line of x went
			e = edit{less - 1, less, less - 1 - (k - 1), less - 1 - (k - 1)}
			k--
		} else { // a line of y came
			e = edit{more, more, more - (k + 1), more - (k + 1) + 1}
			k++
		}
		e.aFrom, e.aTo, e.bFrom, e.bTo = e.aFrom+start, e.aTo+start, e.bFrom+start, e.bTo+start
		if n := len(all); n > 0 && all[n-1].aFrom == e.aTo && all[n-1].bFrom == e.bTo {
			all[n-1].aFrom, all[n-1].bFrom = e.aFrom, e.bFrom
			continue
		}
		all = append(all, e)
	}
	slices.Reverse(all)
	return all
}
