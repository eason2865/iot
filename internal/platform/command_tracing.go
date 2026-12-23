package platform

import (
	"context"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	commandtrace "iot/internal/command/observe"
)

func commandDeliveryContext(ctx context.Context, headers []kafka.Header, storedParent string) context.Context {
	ctx = commandtrace.WithParent(ctx, storedParent)
	origin := trace.SpanContextFromContext(ctx)
	for _, header := range headers {
		if header.Key == "traceparent" {
			candidate := commandtrace.WithParent(ctx, string(header.Value))
			producer := trace.SpanContextFromContext(candidate)
			if !origin.IsValid() || (producer.TraceID() == origin.TraceID() && producer.IsSampled() == origin.IsSampled()) {
				return candidate
			}
			break
		}
	}
	// A manually replayed notification may lack Kafka headers.
	return ctx
}
