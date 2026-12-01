// Package migrations owns the SQL used by both deployment tooling and runtime bootstrap.
package migrations

import _ "embed"

//go:embed 001_init.sql
var baseSQL string

//go:embed 002_energy.sql
var energySQL string

var InitialSQL = baseSQL + "\n" + energySQL
