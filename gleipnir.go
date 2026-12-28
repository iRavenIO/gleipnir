// Package gleipnir holds what the product declares at its root: its migrations.
package gleipnir

import "embed"

// Migrations is here because an embedded folder must lie below the file that embeds it.
//
//go:embed migrations/*.sql
var Migrations embed.FS
