package app

import (
	"strings"
	"testing"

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
			served = append(served, r.Pattern)
		}
	}
	require.ElementsMatch(t, served, described)
}

func TestRoles_AdminAndOwnerOnly(t *testing.T) {
	for _, permission := range []string{api.MayCreate, api.MayRead, api.MayControl} {
		for role, holds := range map[string]bool{"owner": true, "admin": true, "developer": false, "reader": false, "": false} {
			require.Equal(t, holds, authz.RoleHolds(role, permission), "%s %s", role, permission)
		}
	}
}

func TestReadBoot(t *testing.T) {
	all := map[string]string{"ODIN_NAME": "dev", "ODIN_BASE_URL": "http://a", "ODIN_TENANT_ID": "tnt_a", "ODIN_GLEIPNIR_DB_URL": "http://b",
		"ODIN_CACHE_URL": "redis://c"}
	get := func(name string) string { return all[name] }
	_, err := readBoot(get, "api")
	require.NoError(t, err)
	_, err = readBoot(get, "follow")
	require.EqualError(t, err, "missing boot settings: GLEIPNIR_PLACE")
	all["GLEIPNIR_PLACE"] = "fake"
	b, err := readBoot(get, "follow")
	require.NoError(t, err)
	require.Equal(t, "fake", b.placeKind)
	all["ODIN_TENANT_ID"] = "a b"
	_, err = readBoot(get, "api")
	require.EqualError(t, err, "ODIN_TENANT_ID is not an id")
	_, err = openPlace("other")
	require.ErrorContains(t, err, "there is no kind of place")
}
