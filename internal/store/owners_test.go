package store_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/rq"
)

func TestSpaces_EachOwnerHasOneForEver(t *testing.T) {
	s, server, _ := open(t)
	server.Twice(true)
	first, err := s.Spaces(t.Context(), []string{"usr_a", "usr_b", "usr_a"})
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.NotEqual(t, first["usr_a"], first["usr_b"])
	for _, space := range first {
		require.Regexp(t, "^gl-[a-z2-7]{20}$", space)
	}
	more, err := s.Spaces(t.Context(), []string{"usr_b", "usr_c", "usr_a"})
	require.NoError(t, err)
	require.Len(t, more, 3)
	require.Equal(t, first["usr_a"], more["usr_a"])
	require.Equal(t, first["usr_b"], more["usr_b"])
	none, err := s.Spaces(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestSpaces_ManyAtOnceAgree(t *testing.T) {
	s, _, _ := open(t)
	var all sync.WaitGroup
	var mu sync.Mutex
	seen, faults := map[string]bool{}, []error{}
	for i := range 20 {
		all.Go(func() {
			got, err := s.Spaces(t.Context(), []string{"usr_a", fmt.Sprint("usr_", i)})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				faults = append(faults, err)
			}
			seen[got["usr_a"]] = true
		})
	}
	all.Wait()
	require.Empty(t, faults)
	require.Len(t, seen, 1)
	var n int
	require.NoError(t, s.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM gleipnir_owners"}, &n))
	require.Equal(t, 21, n)
}
