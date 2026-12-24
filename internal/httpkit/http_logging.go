package httpkit

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/trace"

	"iot/internal/instrument"
	"iot/internal/observability"
)

// Access logs have an explicit allowlist. Never read/copy bodies, headers,
// query strings, response bodies or arbitrary panic values into request logs.
func SafeHTTPLoggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		response := &accessLogResponse{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if problem := recover(); problem != nil {
				if problem == http.ErrAbortHandler {
					panic(problem)
				}
				response.WriteHeader(http.StatusInternalServerError)
				slog.Error("http handler panic", slog.Any("route", instrument.RouteLabel(r.URL.Path)), slog.Any("stack", string(debug.Stack())))
			}
			fields := []slog.Attr{
				slog.Any("method", r.Method), slog.Any("route", instrument.RouteLabel(r.URL.Path)),
				slog.Any("status", response.status), slog.Any("durationMs", time.Since(start).Milliseconds()),
				slog.Any("requestId", observability.RequestIDFromContext(r.Context())),
			}
			if sc := trace.SpanContextFromContext(r.Context()); sc.IsValid() {
				fields = append(fields, slog.String("trace", sc.TraceID().String()), slog.String("span", sc.SpanID().String()))
			}
			level := slog.LevelInfo
			if response.status >= 500 {
				level = slog.LevelError
			}
			slog.Default().LogAttrs(r.Context(), level, "http request", fields...)
		}()
		next.ServeHTTP(response, r)
	})
}

type accessLogResponse struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *accessLogResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *accessLogResponse) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	if code >= 200 {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *accessLogResponse) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}
