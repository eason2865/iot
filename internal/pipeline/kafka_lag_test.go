package pipeline

import (
	"maps"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

func TestPartitionStallTracksIndependentCommits(t *testing.T) {
	reg := prometheus.NewRegistry()
	stall := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "stall_seconds", Help: "Test stall duration"}, []string{"consumer_group", "topic", "kind", "partition"})
	reg.MustRegister(stall)
	cfg := consumerProbe{kind: "command", ReaderConfig: kafka.ReaderConfig{GroupID: "g", Topic: "t"}}
	progress := make(partitionProgress)
	start := time.Now()
	check := func(minutes int, offsets map[int]int64, want map[string]float64) {
		t.Helper()
		progress.observe(start.Add(time.Duration(minutes)*time.Minute), offsets, stall, cfg)
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]float64{}
		for _, family := range families {
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetName() == "partition" {
						got[label.GetValue()] = metric.GetGauge().GetValue()
					}
				}
			}
		}
		if !maps.Equal(got, want) {
			t.Fatalf("at minute %d got %v want %v", minutes, got, want)
		}
	}
	check(0, map[int]int64{0: -1, 1: 8}, map[string]float64{"0": 0, "1": 0})
	check(6, map[int]int64{0: -1, 1: 11}, map[string]float64{"0": 360, "1": 0})
	check(7, map[int]int64{0: 1}, map[string]float64{"0": 0})
	check(8, nil, nil)
	check(10, map[int]int64{0: 1}, map[string]float64{"0": 0})
	check(11, map[int]int64{}, nil)
}
