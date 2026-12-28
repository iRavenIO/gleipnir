package app

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/install"
)

// The file and the routes that the services register describe the same thing.
func TestOpenAPI_AgreesWithRoutes(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	require.NoError(t, doc.Validate(t.Context()))
	var described, served []string
	for path, item := range doc.Paths.Map() {
		for method := range item.Operations() {
			described = append(described, strings.ToUpper(method)+" "+path)
		}
	}
	for _, service := range Services {
		p := &program{service: service, boot: boot{baseURL: "https://gleipnir.test"}}
		p.install = install.NewReader(nil, clock.System{})
		for _, r := range p.router().Routes() {
			served = append(served, strings.ReplaceAll(r.Pattern, "...}", "}"))
		}
	}
	require.ElementsMatch(t, served, described)
}

func TestRoles_AdminAndOwnerOnly(t *testing.T) {
	for _, permission := range []string{api.MayCreate, api.MayRead, api.MayControl, api.MayManage} {
		for role, holds := range map[string]bool{"owner": true, "admin": true, "developer": false, "reader": false, "": false} {
			require.Equal(t, holds, authz.RoleHolds(role, permission), "%s %s", role, permission)
		}
	}
}

func TestReadBoot(t *testing.T) {
	all := map[string]string{"ODIN_NAME": "dev", "ODIN_BASE_URL": "http://a", "ODIN_TENANT_ID": "tnt_a", "ODIN_GLEIPNIR_DB_URL": "http://b",
		"ODIN_CACHE_URL": "redis://c", "ODIN_QUEUE_URL": "nats://d", "ODIN_KEYSERVICE_URL": "http://e", "ODIN_KEYSERVICE_ROLE": "f"}
	get := func(name string) string { return all[name] }
	_, err := readBoot(get, "api")
	require.NoError(t, err)
	_, err = readBoot(get, "follow")
	require.EqualError(t, err, "missing boot settings: GLEIPNIR_PLACE")
	all["GLEIPNIR_PLACE"] = "fake"
	b, err := readBoot(get, "follow")
	require.NoError(t, err)
	require.Equal(t, "fake", b.placeKind)
	require.Nil(t, b.trust)
	file := filepath.Join(t.TempDir(), "trust")
	all["GLEIPNIR_TRUST_FILE"] = file
	_, err = readBoot(get, "api")
	require.ErrorContains(t, err, "GLEIPNIR_TRUST_FILE")
	for tenant, good := range map[string]bool{"tnt_a": true, "tnt_b": false} {
		require.NoError(t, os.WriteFile(file, []byte(`{"installation":"`+tenant+`","list_key":"`+strings.Repeat("l", 43)+
			`","administrators":["`+strings.Repeat("A", 43)+`="]}`), 0o600))
		b, err = readBoot(get, "follow")
		require.Equal(t, good, err == nil, "%v", err)
	}
	delete(all, "GLEIPNIR_TRUST_FILE")
	all["ODIN_TENANT_ID"] = "a b"
	_, err = readBoot(get, "api")
	require.EqualError(t, err, "ODIN_TENANT_ID is not an id")
	all["ODIN_TENANT_ID"] = "tnt_a"
	delete(all, "ODIN_KEYSERVICE_ROLE")
	delete(all, "ODIN_QUEUE_URL")
	_, err = readBoot(get, "api")
	require.EqualError(t, err, "missing boot settings: ODIN_KEYSERVICE_ROLE, ODIN_QUEUE_URL")
	_, err = readBoot(get, Migrate)
	require.NoError(t, err)
	_, _, err = openPlace("other")
	require.ErrorContains(t, err, "there is no kind of place")
}

func TestUntil(t *testing.T) {
	asked := 0
	require.True(t, until(t.Context(), time.Millisecond, func() bool { asked++; return asked == 3 }))
	require.Equal(t, 3, asked)
	ctx, cancel := context.WithCancel(t.Context())
	require.False(t, until(ctx, time.Millisecond, func() bool { cancel(); return false }))
}
