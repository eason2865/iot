// Print only the TCP endpoints used by the local deployment's dependency probes.
package main

import (
	"fmt"
	"net"
	"os"
	"regexp"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/taosRestful"
)

func main() {
	pg, err := pgconn.ParseConfig(os.Getenv("POSTGRES_DSN"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot read the PostgreSQL endpoint from POSTGRES_DSN")
		os.Exit(1)
	}
	td, err := taosRestful.ParseDSN(os.Getenv("TDENGINE_DSN"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot read the TDengine endpoint from TDENGINE_DSN")
		os.Exit(1)
	}
	if td.Addr == "" {
		td.Addr = "127.0.0.1"
	}
	if td.Port == 0 {
		td.Port = common.DefaultHttpPort
	}
	// The Helm init container passes the host to nc through a shell.
	host := regexp.MustCompile(`^[a-zA-Z0-9_:][a-zA-Z0-9_:.%-]*$`)
	if !host.MatchString(pg.Host) || !host.MatchString(td.Addr) || pg.Port == 0 || td.Port < 1 || td.Port > 65535 {
		fmt.Fprintln(os.Stderr, "local probes require a TCP host and port for each database")
		os.Exit(1)
	}
	// Kubernetes hostAliases accepts IP literals only. Named gateways use cluster DNS.
	gatewayIP := ""
	if ip := net.ParseIP(os.Getenv("DOCKER_GATEWAY_HOST")); ip != nil {
		gatewayIP = ip.String()
	}
	fmt.Println(pg.Host, pg.Port, td.Addr, td.Port, gatewayIP)
}
