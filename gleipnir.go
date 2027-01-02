// Package gleipnir holds what the product declares at its root: its settings and its migrations.
package gleipnir

import (
	"embed"

	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/vor/tell"
)

// Migrations is here because an embedded folder must lie below the file that embeds it.
//
//go:embed migrations/*.sql
var Migrations embed.FS

func bound(n float64) *float64 { return &n }

// The settings of runs that reach the installation.
const (
	KeySetting     = "gleipnir.installation.key"
	AddressSetting = "gleipnir.installation.address"
)

// Settings declares the settings of Gleipnir. It needs the object store.
func Settings() *settings.Set {
	return settings.Declare("gleipnir", []settings.Def{
		// The level of a run that names none.
		{Name: "gleipnir.level.default", Type: "text", Default: "normal", Allowed: []string{"normal", "isolated"}},
		// Who may ask for which level: a group, or * for everybody, and its levels with commas between them. Empty: everybody may ask for every level.
		{Name: "gleipnir.run.levels", Type: "map", Default: map[string]string{}},
		// The programs that may start a run with an origin: the client of a key (kcl_...) and the short name of its product.
		{Name: "gleipnir.origin.clients", Type: "map", Default: map[string]string{}},
		// How many records may wait for the ledger before a run at a lower level than it asked for is refused.
		{Name: "gleipnir.ledger.waiting", Type: "number", Default: tell.Most, Min: bound(1000), Max: bound(1_000_000)},
		// The key of the service at Heimdall: one of the installation that belongs to a key client and has the scope heimdall.run.issue, and
		// run:<scope> for each scope that a run may have. Without it no run reaches the installation.
		{Name: KeySetting, Type: "secret", WriteRole: "admin"},
		// The address at which a program in a cluster finds the installation. Empty: the base address.
		{Name: AddressSetting, Type: "text", Default: ""},
	}).Needs("object_store")
}
