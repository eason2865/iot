<script setup lang="ts">
import type { StorageSettings } from "./insights";
const model = defineModel<StorageSettings>({ required: true });
const fields = [
  ["capacityKwh", "容量 (kWh)"],
  ["chargeKw", "最大充电功率 (kW)"],
  ["dischargeKw", "最大放电功率 (kW)"],
  ["initialPct", "期初及期末电量 (%)"],
  ["reservePct", "最低备用 (%)"],
  ["maxPct", "电量上限 (%)"],
  ["chargeEfficiency", "充电效率 (0–1)"],
  ["dischargeEfficiency", "放电效率 (0–1)"],
] as const;
</script>
<template>
  <div class="settings">
    <label
      >同站点电池设备 ID<input v-model.trim="model.batteryDevice" required
    /></label>
    <label
      >电池功率测点<input
        v-model.trim="model.batteryPowerMetric"
        placeholder="净购电表必填，原始负荷表留空"
    /></label>
    <label v-if="model.batteryPowerMetric"
      ><input type="checkbox" v-model="model.dischargeNegative" />
      电池放电记为负值</label
    >
    <label v-for="[key, label] in fields" :key="key"
      >{{ label
      }}<input
        v-model.number="model[key]"
        required
        type="number"
        step="any"
        min="0"
    /></label>
  </div>
  <details>
    <summary>逐小时购电价（元/kWh）</summary>
    <div class="prices">
      <label v-for="(_, i) in model.hourlyPrices" :key="i"
        >{{ String(i).padStart(2, "0") }} 时
        <input
          v-model.number="model.hourlyPrices[i]"
          required
          type="number"
          min="0"
          max="100"
          step="any"
        />
      </label>
    </div>
  </details>
</template>
<style scoped>
.settings,
.prices {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
  gap: 12px;
  margin: 12px 0;
}
.prices {
  grid-template-columns: repeat(auto-fit, minmax(78px, 1fr));
}
label {
  display: grid;
  gap: 4px;
  color: var(--soft);
}
input {
  width: 100%;
}
input[type="checkbox"] {
  width: auto;
}
</style>
