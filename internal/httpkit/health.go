package httpkit

import (
	"context"
	"net/http"

	"iot/internal/instrument"
	"iot/internal/observability"
)

type Config struct {
	ServiceName    string
	PingStore      func(context.Context) error
	Metrics        *instrument.Metrics
	MetricsPath    string
	ReadinessCheck func(context.Context) error
}

type App struct {
	serviceName    string
	pingStore      func(context.Context) error
	metrics        *instrument.Metrics
	router         http.Handler
	readinessCheck func(context.Context) error
}

func New(cfg Config) *App {
	app := &App{
		serviceName:    cfg.ServiceName,
		pingStore:      cfg.PingStore,
		readinessCheck: cfg.ReadinessCheck,
	}
	if cfg.Metrics == nil {
		cfg.Metrics = instrument.NewMetrics()
	}
	app.metrics = cfg.Metrics
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = "/metrics"
	}
	app.router = app.routes(cfg.MetricsPath)
	return app
}

func (a *App) Router() http.Handler {
	return a.router
}

func (a *App) routes(metricsPath string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", a.healthHandler)
	mux.HandleFunc("/readyz", a.readyHandler)
	mux.Handle(metricsPath, a.metrics.Handler())
	return observability.RequestIDHTTPMiddleware(a.metrics.HTTPMiddleware()(mux))
}
