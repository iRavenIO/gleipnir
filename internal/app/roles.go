package app

import (
	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/odin/pkg/authz"
)

func init() {
	for _, role := range []string{"admin", "owner"} {
		authz.RegisterRole(role, api.MayCreate, api.MayRead, api.MayControl, api.MayManage)
	}
}
