package pipeline

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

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
		calls := 0
		var reader consumerReader = interruptedReader{fetch: func(ctx context.Context) (kafka.Message, error) {
			calls++
			if calls <= 3 {
				return kafka.Message{}, kafka.NotCoordinatorForGroup
			}
			if calls == 4 {
				if gauge("iot_kafka_consecutive_fetch_errors") != 3 || gauge("iot_kafka_last_fetch_timestamp_seconds") != 0 || gauge("iot_worker_component_up") != 1 {
					t.Error("reader liveness must not mask fetch failures")
				}
				return kafka.Message{Offset: 7}, nil
			}
			<-ctx.Done()
			return kafka.Message{}, ctx.Err()
		}}
		err := w.consume(ctx, &reader, "telemetry", 1, func(_ context.Context, batch []kafka.Message) error {
			if len(batch) != 1 || batch[0].Offset != 7 {
				t.Error("unexpected batch")
			}
			cancel()
			return nil
		})
		if (err != nil && !errors.Is(err, context.Canceled)) || gauge("iot_kafka_consecutive_fetch_errors") != 0 || gauge("iot_kafka_last_fetch_timestamp_seconds") <= 0 || gauge("iot_worker_component_up") != 0 {
			t.Fatalf("unexpected recovery, err=%v", err)
		}
	})
}
