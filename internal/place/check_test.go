package place

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReady(t *testing.T) {
	require.True(t, Ready(""), "an older controller does not check")
	require.True(t, Ready(`{}`))
	require.True(t, Ready(`{"lines":[{"name":"keys","state":"missing"},{"name":"a","state":"not checked","refuses":true}]}`))
	require.False(t, Ready(`{"lines":[{"name":"kinds","state":"missing","refuses":true}]}`))
	require.False(t, Ready(`{"lines":1}`))
}

// The installation takes 16 KiB. A longer check would cost the member its contact.
func TestShort(t *testing.T) {
	var c Check
	for range 16 {
		c.Lines = append(c.Lines, Line{Name: strings.Repeat("n", 24), State: NotChecked, Say: strings.Repeat("ö", 5000), Refuses: true})
	}
	b, err := json.Marshal(c.Short())
	require.NoError(t, err)
	require.Less(t, len(b), 16<<10)
	require.Len(t, []rune(c.Lines[0].Say), 5000, "the check itself stays whole")
}
