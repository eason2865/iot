package pipeline

import (
	"context"
	"errors"
	"strconv"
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
	stall := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_partition_stall_seconds", Help: "Observed time with backlog and no committed offset change on a partition."}, append(labels, "partition"))
	w.metrics.Registry().MustRegister(lag, up, reachable, stall)
	progress := make([]partitionProgress, len(configs))
	for i := range progress {
		progress[i] = make(partitionProgress)
	}
	client := &kafka.Client{Transport: kafkaclient.Transport(), Addr: kafka.TCP(configs[0].Brokers...)}
	for ctx.Err() == nil {
		for i, cfg := range configs {
			op, cancel := context.WithTimeout(ctx, 5*time.Second)
			sample, responded, err := probeConsumerLag(op, client, cfg.ReaderConfig)
			broker := reachable.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind)
			if responded {
				broker.Set(1)
			} else {
				broker.Set(0)
			}
			cancel()
			// Only complete samples carry offsets. A failed probe breaks continuity.
			progress[i].observe(time.Now(), sample.pending, stall, cfg)
			if err != nil {
				up.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(0)
				lag.DeleteLabelValues(cfg.GroupID, cfg.Topic, cfg.kind)
				continue
			}
			lag.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(float64(sample.total))
			up.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind).Set(1)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

type lagSample struct {
	total int64
	// Raw group offsets for backlogged partitions only. Retention advancing
	// the log start must not look like a successful commit.
	pending map[int]int64
}

type partitionProgress map[int]struct {
	offset int64
	since  time.Time
}

func (progress partitionProgress) observe(now time.Time, pending map[int]int64, stall *prometheus.GaugeVec, cfg consumerProbe) {
	for id := range progress {
		if _, ok := pending[id]; !ok {
			delete(progress, id)
			stall.DeleteLabelValues(cfg.GroupID, cfg.Topic, cfg.kind, strconv.Itoa(id))
		}
	}
	for id, offset := range pending {
		state, ok := progress[id]
		if !ok || state.offset != offset {
			state.offset, state.since = offset, now
			progress[id] = state
		}
		stall.WithLabelValues(cfg.GroupID, cfg.Topic, cfg.kind, strconv.Itoa(id)).Set(now.Sub(state.since).Seconds())
	}
}

var errMissingOffsets = errors.New("incomplete Kafka partition offsets")

func probeConsumerLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig) (lagSample, bool, error) {
	topic := cfg.Topic
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return lagSample{}, false, err
	}
	n, err := groupLag(ctx, client, cfg, meta)
	return n, true, err
}

func groupLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig, meta *kafka.MetadataResponse) (lagSample, error) {
	topic := cfg.Topic
	if len(meta.Topics) != 1 || meta.Topics[0].Error != nil || len(meta.Topics[0].Partitions) == 0 {
		return lagSample{}, errMissingOffsets
	}
	var ids []int
	for _, p := range meta.Topics[0].Partitions {
		if p.Error != nil {
			return lagSample{}, p.Error
		}
		ids = append(ids, p.ID)
	}
	offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: cfg.GroupID, Topics: map[string][]int{topic: ids}})
	if err != nil {
		return lagSample{}, err
	}
	if offsets.Error != nil {
		return lagSample{}, offsets.Error
	}
	committed := map[int]int64{}
	for _, p := range offsets.Topics[topic] {
		if p.Error != nil {
			return lagSample{}, p.Error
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
		return lagSample{}, err
	}
	last, err := bounds(kafka.LastOffset)
	if err != nil {
		return lagSample{}, err
	}
	sample := lagSample{pending: make(map[int]int64)}
	for _, id := range ids {
		start, a := first[id]
		end, b := last[id]
		next, c := committed[id]
		if !a || !b || !c || start < 0 || end < start {
			return lagSample{}, errMissingOffsets
		}
		if next < 0 && cfg.StartOffset == kafka.LastOffset {
			next = end
		}
		if lag := end - max(start, next); lag > 0 {
			sample.total += lag
			sample.pending[id] = committed[id]
		}
	}
	return sample, nil
}
