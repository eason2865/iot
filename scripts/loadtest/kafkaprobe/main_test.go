package main

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestProbeRequiresControllerAndPartitionLeaders(t *testing.T) {
	broker := kafka.Broker{ID: 1, Host: "kafka", Port: 9092}
	m := &kafka.MetadataResponse{Brokers: []kafka.Broker{broker}}
	if checkMetadata(m) == nil {
		t.Fatal("accepted missing controller")
	}
	m.Controller = broker
	if err := checkMetadata(m); err != nil {
		t.Fatal("empty broker at startup:", err)
	}
	m.Topics = []kafka.Topic{{Name: "commands", Partitions: []kafka.Partition{{Leader: broker}, {ID: 1}}}}
	if checkMetadata(m) == nil {
		t.Fatal("accepted a leaderless partition")
	}
	m.Topics[0].Partitions[1].Leader = broker
	if err := checkMetadata(m); err != nil {
		t.Fatal(err)
	}
	m.Topics[0].Error = kafka.TopicAuthorizationFailed
	if checkMetadata(m) == nil {
		t.Fatal("ignored topic error")
	}
}
