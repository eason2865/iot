package observability

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

var tracing struct {
	sync.Mutex
	provider *sdktrace.TracerProvider
}

func StartTracing(serviceName string) {
	cfg := traceSettings(serviceName)
	if cfg.Disabled {
		return
	}
	tracing.Lock()
	defer tracing.Unlock()
	if tracing.provider != nil {
		return
	}
	exporter, err := newExporter(cfg)
	if err != nil {
		log.Printf("trace exporter unavailable: %v", err)
		return
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", cfg.Name))),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.Sampler))),
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(time.Second), sdktrace.WithMaxQueueSize(256), sdktrace.WithMaxExportBatchSize(64)),
	)
	tracing.provider = provider
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
}

func StopTracing() {
	tracing.Lock()
	provider := tracing.provider
	tracing.provider = nil
	tracing.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if provider != nil {
		_ = provider.Shutdown(ctx)
	}
}

func newExporter(cfg traceConfig) (sdktrace.SpanExporter, error) {
	switch cfg.Batcher {
	case "otlpgrpc":
		return otlptracegrpc.New(context.Background(), otlptracegrpc.WithEndpoint(cfg.Endpoint), otlptracegrpc.WithInsecure())
	case "otlphttp":
		opts := []otlptracehttp.Option{otlptracehttp.WithEndpoint(cfg.Endpoint)}
		if cfg.OtlpHttpPath != "" {
			opts = append(opts, otlptracehttp.WithURLPath(cfg.OtlpHttpPath))
		}
		if !cfg.OtlpHttpSecure {
			opts = append(opts, otlptracehttp.WithInsecure())
		}
		return otlptracehttp.New(context.Background(), opts...)
	case "file":
		if err := os.MkdirAll(filepath.Dir(cfg.Endpoint), 0o755); err != nil {
			return nil, err
		}
		writer := &traceFileWriter{path: cfg.Endpoint, maxBytes: traceFileMaxBytes, backups: traceFileBackups}
		// Discard oversized files from the old unbounded exporter on restart.
		if err := writer.cleanOversized(); err != nil {
			return nil, err
		}
		return stdouttrace.New(stdouttrace.WithWriter(writer))
	default:
		return nil, fmt.Errorf("unknown OTEL_BATCHER %q", cfg.Batcher)
	}
}

// A valid unsampled parent suppresses readiness RPC spans on both sides of
// the gateway/core boundary, including when root sampling is configured as 1.
func ProbeContext(ctx context.Context) context.Context {
	sc := oteltrace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		id := NewRequestID()
		traceID, _ := oteltrace.TraceIDFromHex(id)
		spanID, _ := oteltrace.SpanIDFromHex(id[:16])
		sc = oteltrace.NewSpanContext(oteltrace.SpanContextConfig{TraceID: traceID, SpanID: spanID})
	}
	ctx = oteltrace.ContextWithSpanContext(ctx, sc.WithTraceFlags(sc.TraceFlags()&^oteltrace.FlagsSampled))
	// Readiness must also suppress the core span when the RPC client has no
	// tracing interceptor configured; overwrite any inherited sampled header.
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	for key, value := range carrier {
		md.Set(key, value)
	}
	return metadata.NewOutgoingContext(ctx, md)
}
