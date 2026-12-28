// Package gleipnir holds what the product declares at its root: its settings and its migrations.
package gleipnir

import (
	"embed"

	"github.com/iRavenIO/odin/pkg/settings"
)

// Migrations is here because an embedded folder must lie below the file that embeds it.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Settings declares the settings of Gleipnir. It has none of its own yet and needs the object store.
func Settings() *settings.Set {
	return settings.Declare("gleipnir", nil).Needs("object_store")
}
