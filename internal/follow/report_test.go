package follow

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/archive"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/files"
	"github.com/iRavenIO/odin/pkg/ids"
)

func TestReport_GetsTheFolderAndWhatTheLinesGave(t *testing.T) {
	b := open(t)
	ctx := t.Context()
	folder := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(folder, "lines", "one"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(folder, "lines", "one", "end.json"), []byte("the caller's own"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(folder, "kept"), []byte("k"), 0o644))
	var in bytes.Buffer
	require.NoError(t, archive.Pack(&in, folder))
	set := domain.Set{ID: ids.New("set"), Owner: "usr_a", Limits: domain.Limits{TimeSeconds: 3600}, Inputs: b.declared(in.String())}
	at, err := b.store.Place(ctx, "")
	require.NoError(t, err)
	set.Place = at.ID
	_, err = b.store.CreateSet(ctx, set, "s", "")
	require.NoError(t, err)
	b.send(set.ID, 0, in.String())
	require.NoError(t, b.store.AddLines(ctx, set.ID, []domain.PlanLine{
		{Name: "one", Command: []string{"exit", "3"}, Outputs: []string{"a/b", "c"}}, {Name: "two", Command: []string{"exit", "0"}, Outputs: []string{"large", "small"}}}))
	require.NoError(t, b.store.Admit(ctx, set.ID, 1))
	require.NoError(t, b.store.Admit(ctx, set.ID, 2))
	stop := b.run(b.follower("cpy_a"))
	for n := 1; n <= 2; n++ {
		lines, err := b.store.Lines(ctx, set.ID)
		require.NoError(t, err)
		r, err := b.store.LineRun(ctx, set, lines[n])
		require.NoError(t, err)
		end, cause := b.ended(r.ID)
		require.Equal(t, domain.Failed, end)
		if n == 2 {
			require.Equal(t, "The command ended with the status 0. A named output is larger than 64 MiB and was not kept.", cause)
		}
		require.NoError(t, b.store.EndLine(ctx, set.ID, n, domain.LineRunning, domain.LineFailed, cause))
	}
	require.NoError(t, b.store.EndLine(ctx, set.ID, 0, domain.LineWaiting, domain.LineCompleted, ""))
	require.NoError(t, b.store.BeginLines(ctx, set.ID))
	require.NoError(t, b.store.BeginReport(ctx, set.ID))
	require.NoError(t, b.store.Admit(ctx, set.ID, domain.ReportLine))
	lines, err := b.store.Lines(ctx, set.ID)
	require.NoError(t, err)
	r, err := b.store.LineRun(ctx, set, lines[3])
	require.NoError(t, err)
	b.ended(r.ID)
	stop()

	// The stand gives what it got as its patch.
	got, err := b.files.Get(ctx, files.Result(files.OfRun(r), 0))
	require.NoError(t, err)
	out := t.TempDir()
	require.NoError(t, archive.Unpack(ctx, got, out, 1<<20))
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(out, filepath.FromSlash(name)))
		require.NoError(t, err)
		return string(b)
	}
	require.Equal(t, "k", read("kept"))
	require.JSONEq(t, `{"name":"one","end":"failed","cause":"The command ended with the status 3.","exit_status":3}`, read("lines/one/end.json"))
	require.Equal(t, "a/b", read("lines/one/a/b"))
	require.Equal(t, "c", read("lines/one/c"))
	require.Contains(t, read("lines/two/end.json"), `"exit_status":0`)
	require.Equal(t, "small", read("lines/two/small"))
	require.NoFileExists(t, filepath.Join(out, "lines", "two", "large"))
}
