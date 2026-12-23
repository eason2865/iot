// Package observe carries a command trace across asynchronous delivery boundaries.
package observe

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Commands can outlive a pod. Carry only the W3C parent, never HTTP baggage,
// tenant identifiers, payloads or credentials, across durable boundaries.
func Parent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

func WithParent(ctx context.Context, parent string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
}

func Start(ctx context.Context, operation, id string, kind trace.SpanKind, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	opts = append(opts, trace.WithSpanKind(kind))
	if id != "" {
		opts = append(opts, trace.WithAttributes(attribute.String("iot.command.id", id)))
	}
	return otel.Tracer("iot/commands").Start(ctx, operation, opts...)
}

func End(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "operation failed")
	}
	span.End()
}

func Elapsed(span trace.Span, key string, from, to time.Time) {
	if !from.IsZero() && !to.Before(from) {
		span.SetAttributes(attribute.Int64(key, to.Sub(from).Milliseconds()))
	}
}
