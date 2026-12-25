package pipeline

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/instrument"
)

type interruptedReader struct {
	consumerReader
	fetch func(context.Context) (kafka.Message, error)
}

func (r interruptedReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return r.fetch(ctx)
}

func TestConsumerSurvivesRepeatedCoordinatorOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := instrument.NewMetrics()
		w := Worker{metrics: m}
		gauge := func(name string) float64 {
			families, err := m.Registry().Gather()
			if err != nil {
				t.Error(err)
				return -1
			}
			for _, f := range families {
				if f.GetName() == name {
					return f.Metric[0].GetGauge().GetValue()
				}
			}
			t.Errorf("missing %s", name)
			return 0
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// Two sustained outages separated by a successful fetch. Virtual time
		// keeps the real retry loop and its backoff under test.
		const failures = 120
		started := time.Now()
		calls, handled := 0, 0
		var lastSuccess float64
		var reader consumerReader = interruptedReader{fetch: func(ctx context.Context) (kafka.Message, error) {
			calls++
			if calls <= 2*(failures+1) {
				if calls%(failures+1) != 0 {
					return kafka.Message{}, kafka.NotCoordinatorForGroup
				}
				if gauge("iot_kafka_consecutive_fetch_errors") != failures || gauge("iot_kafka_last_fetch_timestamp_seconds") != lastSuccess || gauge("iot_worker_component_up") != 1 {
					t.Error("reader liveness must not mask fetch failures")
				}
				lastSuccess = float64(time.Now().Unix())
				return kafka.Message{Offset: int64(calls / (failures + 1))}, nil
			}
			<-ctx.Done()
			return kafka.Message{}, ctx.Err()
		}}
		err := w.consume(ctx, &reader, "telemetry", 1, func(_ context.Context, batch []kafka.Message) error {
			for _, message := range batch {
				handled++
				if message.Offset != int64(handled) {
					t.Errorf("unexpected offset %d after recovery", message.Offset)
				}
			}
			if handled >= 2 {
				cancel()
			}
			return nil
		})
		if handled != 2 || time.Since(started) < 2*time.Minute {
			t.Fatalf("handled=%d elapsed=%s", handled, time.Since(started))
		}
		if (err != nil && !errors.Is(err, context.Canceled)) || gauge("iot_kafka_consecutive_fetch_errors") != 0 || gauge("iot_kafka_last_fetch_timestamp_seconds") <= 0 || gauge("iot_worker_component_up") != 0 {
			t.Fatalf("unexpected recovery, err=%v", err)
		}
	})
}
