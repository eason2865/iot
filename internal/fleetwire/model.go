// Package fleetwire maps versioned product models across the Fleet RPC boundary.
package fleetwire

import (
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

func Encode(m productmodel.Model) *pb.FleetModel {
	out := &pb.FleetModel{Id: m.ID, Label: m.Label, Version: int32(m.Version), SupportsOta: m.SupportsOTA}
	for _, v := range m.Metrics {
		out.Metrics = append(out.Metrics, EncodeMetric(v))
	}
	for _, v := range m.Commands {
		c := &pb.FleetCommandDefinition{Name: v.Name}
		for _, p := range v.Parameters {
			c.Parameters = append(c.Parameters, &pb.FleetCommandParameter{Key: p.Key, Choices: p.Choices, Min: p.Min, Max: p.Max})
		}
		out.Commands = append(out.Commands, c)
	}
	return out
}
func Decode(m *pb.FleetModel) productmodel.Model {
	out := productmodel.Model{ID: m.GetId(), Label: m.GetLabel(), Version: int(m.GetVersion()), SupportsOTA: m.GetSupportsOta()}
	for _, v := range m.GetMetrics() {
		out.Metrics = append(out.Metrics, DecodeMetric(v))
	}
	for _, v := range m.GetCommands() {
		c := productmodel.CommandDefinition{Name: v.GetName()}
		for _, p := range v.GetParameters() {
			c.Parameters = append(c.Parameters, productmodel.CommandParameter{Key: p.GetKey(), Min: p.GetMin(), Max: p.GetMax(), Choices: p.GetChoices()})
		}
		out.Commands = append(out.Commands, c)
	}
	return out
}

func EncodeMetric(v productmodel.Metric) *pb.FleetMetric {
	return &pb.FleetMetric{Key: v.Key, Label: v.Label, Unit: v.Unit, Min: v.Min, Max: v.Max}
}

func DecodeMetric(v *pb.FleetMetric) productmodel.Metric {
	return productmodel.Metric{Key: v.GetKey(), Label: v.GetLabel(), Unit: v.GetUnit(), Min: v.GetMin(), Max: v.GetMax()}
}
