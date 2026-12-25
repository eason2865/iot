package pipeline

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"iot/internal/kafkaclient"
)

// Match lag to fetch progress without relying on configured topic or group names.
type consumerProbe struct {
	kind string
	kafka.ReaderConfig
}

// The committed offset belongs to the group, not the reader's local buffer.
func (w *Worker) monitorConsumerLag(ctx context.Context, configs []consumerProbe) {
	labels := []string{"consumer_group", "topic", "kind"}
	lag := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_consumer_lag", Help: "Sum of partition end offsets minus group committed offsets, bounded by retention."}, labels)
	up := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_lag_sample_up", Help: "Whether all partition offsets were readable."}, labels)
	reachable := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_broker_reachable", Help: "Whether the latest lag probe received a broker metadata response, independent of topic and offset errors."}, labels)
	w.metrics.Registry().MustRegister(lag, up, reachable)
	client := &kafka.Client{Transport: kafkaclient.Transport(), Addr: kafka.TCP(configs[0].Brokers...)}
	for ctx.Err() == nil {
		for _, cfg := range configs {
			op, cancel := context.WithTimeout(ctx, 5*time.Second)
			n, responded, err := probeConsumerLag(op, client, cfg.ReaderConfig)
			broker := reachable.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind)
			if responded {
				broker.Set(1)
			} else {
				broker.Set(0)
			}
			cancel()
			if err != nil {
				up.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(0)
				lag.DeleteLabelValues(cfg.GroupID, cfg.Topic, cfg.kind)
				continue
			}
			lag.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(float64(n))
			up.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(1)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

var errMissingOffsets = errors.New("incomplete Kafka partition offsets")

func probeConsumerLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig) (int64, bool, error) {
	topic := cfg.Topic
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, false, err
	}
	n, err := groupLag(ctx, client, cfg, meta)
	return n, true, err
}

func groupLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig, meta *kafka.MetadataResponse) (int64, error) {
	topic := cfg.Topic
	if len(meta.Topics) != 1 || meta.Topics[0].Error != nil || len(meta.Topics[0].Partitions) == 0 {
		return 0, errMissingOffsets
	}
	var ids []int
	for _, p := range meta.Topics[0].Partitions {
		if p.Error != nil {
			return 0, p.Error
		}
		ids = append(ids, p.ID)
	}
	offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: cfg.GroupID, Topics: map[string][]int{topic: ids}})
	if err != nil {
		return 0, err
	}
	if offsets.Error != nil {
		return 0, offsets.Error
	}
	committed := map[int]int64{}
	for _, p := range offsets.Topics[topic] {
		if p.Error != nil {
			return 0, p.Error
		}
		committed[p.Partition] = p.CommittedOffset
	}
	// Kafka permits only one timestamp per partition per ListOffsets request.
	bounds := func(timestamp int64) (map[int]int64, error) {
		reqs := make([]kafka.OffsetRequest, 0, len(ids))
		for _, id := range ids {
			reqs = append(reqs, kafka.OffsetRequest{Partition: id, Timestamp: timestamp})
		}
		result, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: reqs}})
		if err != nil {
			return nil, err
		}
		values := map[int]int64{}
		for _, p := range result.Topics[topic] {
			if p.Error != nil {
				return nil, p.Error
			}
			if timestamp == kafka.FirstOffset {
				values[p.Partition] = p.FirstOffset
			} else {
				values[p.Partition] = p.LastOffset
			}
		}
		return values, nil
	}
	first, err := bounds(kafka.FirstOffset)
	if err != nil {
		return 0, err
	}
	last, err := bounds(kafka.LastOffset)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, id := range ids {
		start, a := first[id]
		end, b := last[id]
		next, c := committed[id]
		if !a || !b || !c || start < 0 || end < start {
			return 0, errMissingOffsets
		}
		if next < 0 && cfg.StartOffset == kafka.LastOffset {
			next = end
		}
		total += max(0, end-max(start, next))
	}
	return total, nil
}
