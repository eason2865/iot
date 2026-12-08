// Package migrations owns the SQL used by both deployment tooling and runtime bootstrap.
package migrations

import _ "embed"

//go:embed 001_init.sql
var baseSQL string

//go:embed 002_fleet.sql
var fleetSQL string

//go:embed 003_insights.sql
var insightsSQL string

//go:embed 004_ota.sql
var otaSQL string

var InitialSQL = baseSQL + "\n" + fleetSQL + "\n" + insightsSQL + "\n" + otaSQL
