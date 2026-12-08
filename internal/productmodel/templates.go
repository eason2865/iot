package productmodel

import "slices"

const VehicleProduct = "connected-vehicle"
const StorageProduct = "energy-storage"
const VPPProduct = "virtual-power-plant"

var catalog = []Model{
	{ID: StorageProduct, SupportsOTA: true, Label: "储能系统", Version: 1, Metrics: []Metric{
		{"soc", "荷电状态", "%", 0, 100}, {"soh", "健康状态", "%", 0, 100},
		{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
		{"batteryTemperatureC", "电池温度", "°C", -60, 180},
		{"availableEnergyKwh", "可用能量", "kWh", 0, 1e8},
	}},
	{ID: VPPProduct, Label: "虚拟电厂聚合资源", Version: 1, Metrics: []Metric{
		{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
		{"availableUpKw", "可上调容量", "kW", 0, 1e7},
		{"availableDownKw", "可下调容量", "kW", 0, 1e7},
		{"baselinePowerKw", "基线功率", "kW", -1e7, 1e7},
	}},
	{ID: VehicleProduct, SupportsOTA: true, Label: "车联网终端", Version: 1, Metrics: []Metric{
		{"speedKmh", "车速", "km/h", 0, 400},
		{"odometerKm", "累计里程", "km", 0, 1e8},
		{"tractionBatterySocPct", "动力电池电量", "%", 0, 100},
		{"fuelLevelPct", "燃油余量", "%", 0, 100},
	}},
}

func Templates() []Model {
	result := slices.Clone(catalog)
	for i := range result {
		result[i].Metrics = slices.Clone(result[i].Metrics)
	}
	return result
}

func Template(id string) (Model, bool) {
	for _, model := range catalog {
		if model.ID == id {
			return model, true
		}
	}
	return Model{}, false
}
