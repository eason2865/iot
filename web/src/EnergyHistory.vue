<script setup lang="ts">
import { computed } from "vue";

export type EnergyPoint = { at: string; value: number; samples: number };
const props = defineProps<{ points: EnergyPoint[]; from: string; to: string; unit: string }>();
const domain = computed(() => {
  const values = props.points.map(point => point.value);
  const low = Math.min(...values), high = Math.max(...values);
  const gap = high - low || Math.max(Math.abs(high) * 0.08, 1);
  return { low: low - gap / 10, high: high + gap / 10 };
});
const coordinates = computed(() => {
  const start = Date.parse(props.from), end = Date.parse(props.to);
  const {low,high} = domain.value;
  return props.points.map(point => ({
    x: 62 + (Date.parse(point.at) - start) * 684 / (end - start),
    y: 161 - (point.value - low) * 145 / (high - low),
  }));
});
const labels = computed(() => [domain.value.high, (domain.value.low + domain.value.high)/2, domain.value.low]);
const format = (value: number) => new Intl.NumberFormat("zh-CN", { maximumSignificantDigits: 5 }).format(value);
</script>

<template>
  <p v-if="!points.length" class="empty">该时段暂无测点数据</p>
  <template v-else>
    <svg class="energy-chart" viewBox="0 0 760 181" role="img" :aria-label="'测点历史曲线，单位 ' + unit">
      <g v-for="(label,i) in labels" :key="i">
        <text x="58" :y="20 + 72.5 * i" text-anchor="end">{{ format(label) }}</text>
        <line x1="63" x2="746" :y1="16 + 72.5 * i" :y2="16 + 72.5 * i"/>
      </g>
      <polyline :points="coordinates.map(p => p.x + ',' + p.y).join(' ')" />
      <circle v-for="({x,y},index) in coordinates" :key="index" :cx="x" :cy="y" r="3.2">
        <title>{{ new Date(points[index].at).toLocaleString() }} · {{ format(points[index].value) }} {{ unit }}</title>
      </circle>
    </svg>
    <div class="energy-axis muted"><time :datetime="from">{{ new Date(from).toLocaleString() }}</time><time :datetime="to">{{ new Date(to).toLocaleString() }}</time></div>
    <details><summary>查看数值</summary><table>
      <thead><tr><th>时间段起点</th><th>平均值 {{ unit }}</th><th>样本数</th></tr></thead>
      <tbody><tr v-for="p in points" :key="p.at"><td>{{ new Date(p.at).toLocaleString() }}</td><td>{{ format(p.value) }}</td><td>{{ p.samples }}</td></tr></tbody>
    </table></details>
  </template>
</template>

<style scoped>
.energy-chart { width: 100%; max-height: 310px; }
.energy-chart text { fill: var(--muted); font-size: 11px; }
.energy-chart line { stroke: var(--border); }
.energy-chart polyline { stroke: var(--accent); stroke-width: 2; fill: none; }
.energy-chart circle { fill: var(--accent); }
.energy-axis { display: flex; justify-content: space-between; gap: 8px; padding-inline-start: 7%; font-size: 12px; margin-bottom: 12px; }
</style>
