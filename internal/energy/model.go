// Package energy defines the measurements shared by energy devices, storage and console APIs.
package energy

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

const StorageProduct = "energy-storage"
const VPPProduct = "virtual-power-plant"

type Metric struct {
	Key   string  `json:"key"`
	Label string  `json:"label"`
	Unit  string  `json:"unit"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

type Model struct {
	ID      string   `json:"id"`
	Label   string   `json:"label"`
	Version int      `json:"version"`
	Metrics []Metric `json:"metrics"`
}

var catalog = []Model{
	{StorageProduct, "储能系统", 1, []Metric{
		{"soc", "荷电状态", "%", 0, 100}, {"soh", "健康状态", "%", 0, 100},
		{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
		{"batteryTemperatureC", "电池温度", "°C", -60, 180},
		{"availableEnergyKwh", "可用能量", "kWh", 0, 1e8},
	}},
	{VPPProduct, "虚拟电厂聚合资源", 1, []Metric{
		{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
		{"availableUpKw", "可上调容量", "kW", 0, 1e7},
		{"availableDownKw", "可下调容量", "kW", 0, 1e7},
		{"baselinePowerKw", "基线功率", "kW", -1e7, 1e7},
	}},
}

func Models() []Model {
	result := slices.Clone(catalog)
	for i := range result {
		result[i].Metrics = slices.Clone(result[i].Metrics)
	}
	return result
}

func SupportsProduct(id string) bool {
	_, ok := findModel(id)
	return ok
}

func findModel(id string) (Model, bool) {
	for _, model := range catalog {
		if model.ID == id {
			return model, true
		}
	}
	return Model{}, false
}

func FindMetric(product, key string) (Metric, bool) {
	model, _ := findModel(product)
	for _, metric := range model.Metrics {
		if metric.Key == key {
			return metric, true
		}
	}
	return Metric{}, false
}

var ErrInvalidInput = errors.New("invalid energy input")

func Measurements(product string, payload json.RawMessage) (map[string]float64, error) {
	model, ok := findModel(product)
	if !ok {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrInvalidInput
	}
	values := make(map[string]float64, len(model.Metrics))
	for _, metric := range model.Metrics {
		raw, exists := fields[metric.Key]
		if !exists {
			continue
		}
		var value *float64
		if err := json.Unmarshal(raw, &value); err != nil || value == nil || !metric.Contains(*value) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidInput, metric.Key)
		}
		values[metric.Key] = *value
	}
	return values, nil
}

func (metric Metric) Contains(value float64) bool {
	return value >= metric.Min && value <= metric.Max
}
