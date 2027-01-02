package main

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/place"
)

func TestCheckPlace_Shown(t *testing.T) {
	ok := place.Line{Name: "kinds", State: place.OK, Say: "There."}
	not := place.Line{Name: "keys", State: place.NotChecked, Say: "Your word."}
	for name, c := range map[string]struct {
		lines []place.Line
		says  string
		err   error
	}{
		"good":          {[]place.Line{ok}, "\nNothing is missing.\n", nil},
		"a warning":     {[]place.Line{{Name: "store", State: place.OK, Say: "SQLite.", Warning: true}}, "ok, but      store                    SQLite.\n", nil},
		"not all":       {[]place.Line{ok, not}, "Nothing is missing in what was checked. Not checked: 1.", nil},
		"runs go on":    {[]place.Line{{Name: "keys", State: place.Missing}}, "Missing: 1. Not checked: 0.", nil},
		"runs are held": {[]place.Line{not, {Name: "kinds", State: place.Missing, Refuses: true}}, "Missing: 1. Not checked: 1.", errNotReady},
	} {
		var out bytes.Buffer
		require.ErrorIs(t, shown(place.Check{Lines: c.lines}, false, &out), c.err, name)
		require.Contains(t, out.String(), c.says, name)
	}
	var out bytes.Buffer
	require.NoError(t, shown(place.Check{Store: place.StoreEtcd, Lines: []place.Line{ok}}, true, &out))
	require.Contains(t, out.String(), `"store": "etcd"`)
}

func TestCheckPlace_Usage(t *testing.T) {
	nowhere := filepath.Join(t.TempDir(), "none")
	env := func(name string) string { return map[string]string{"KUBECONFIG": nowhere + ":other"}[name] }
	for _, args := range [][]string{{"a"}, {"--unknown"}, {"--image"}} {
		require.ErrorIs(t, checkCommand(t.Context(), args, env, &bytes.Buffer{}), errUsage, args)
	}
	require.ErrorContains(t, checkCommand(t.Context(), nil, env, &bytes.Buffer{}), nowhere+" cannot be read")
}
