package instrument

import (
	"database/sql"

	"github.com/prometheus/client_golang/prometheus/collectors"
)

func (m *Metrics) RegisterPool(db *sql.DB, name string) {
	m.registry.MustRegister(collectors.NewDBStatsCollector(db, name))
}
