package platform

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

const StorageProduct = "energy-storage"
const VPPProduct = "virtual-power-plant"

type EnergyMetric struct {
	Key   string  `json:"key"`
	Label string  `json:"label"`
	Unit  string  `json:"unit"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

type EnergyModel struct {
	ID      string         `json:"id"`
	Label   string         `json:"label"`
	Version int            `json:"version"`
	Metrics []EnergyMetric `json:"metrics"`
}

func EnergyModels() []EnergyModel {
	return []EnergyModel{
		{StorageProduct, "储能系统", 1, []EnergyMetric{
			{"soc", "荷电状态", "%", 0, 100}, {"soh", "健康状态", "%", 0, 100},
			{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
			{"batteryTemperatureC", "电池温度", "°C", -60, 180},
			{"availableEnergyKwh", "可用能量", "kWh", 0, 1e8},
		}},
		{VPPProduct, "虚拟电厂聚合资源", 1, []EnergyMetric{
			{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
			{"availableUpKw", "可上调容量", "kW", 0, 1e7},
			{"availableDownKw", "可下调容量", "kW", 0, 1e7},
			{"baselinePowerKw", "基线功率", "kW", -1e7, 1e7},
		}},
	}
}

func energyModel(id string) (EnergyModel, bool) {
	for _, model := range EnergyModels() {
		if model.ID == id {
			return model, true
		}
	}
	return EnergyModel{}, false
}

func energyMetric(product, key string) (EnergyMetric, bool) {
	model, _ := energyModel(product)
	for _, metric := range model.Metrics {
		if metric.Key == key {
			return metric, true
		}
	}
	return EnergyMetric{}, false
}

var ErrEnergyInput = errors.New("invalid energy input")
var ErrEnergyVersion = errors.New("configuration version conflict")

func energyMeasurements(product string, payload json.RawMessage) (map[string]float64, error) {
	model, ok := energyModel(product)
	if !ok {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrEnergyInput
	}
	values := make(map[string]float64, len(model.Metrics))
	for _, metric := range model.Metrics {
		raw, exists := fields[metric.Key]
		if !exists {
			continue
		}
		var value *float64
		if err := json.Unmarshal(raw, &value); err != nil || value == nil || *value < metric.Min || *value > metric.Max {
			return nil, fmt.Errorf("%w: %s", ErrEnergyInput, metric.Key)
		}
		values[metric.Key] = *value
	}
	return values, nil
}

func validEnergyThreshold(value float64, metric EnergyMetric) bool {
	return !math.IsNaN(value) && value >= metric.Min && value <= metric.Max
}
