// Package dbinit makes the deployment schema available to isolated test databases.
package dbinit

import _ "embed"

//go:embed init.sql
var SQL string
