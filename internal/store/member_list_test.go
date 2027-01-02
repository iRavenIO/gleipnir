package store

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/signed/keeper"
)

func TestMigration_HasTheTablesOfTheKeeper(t *testing.T) {
	want, err := keeper.Tables(KeyPrefix)
	require.NoError(t, err)
	have, err := os.ReadFile("../../migrations/0020_member_list.sql")
	require.NoError(t, err)
	require.Contains(t, string(have), want)
}
