<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { computed, ref, watch } from "vue";

import type { FleetPoint } from "./types";
const props = defineProps<{ points: FleetPoint[]; from: string; to: string; unit: string; bucketMs: number }>();
// Match the coordinate system to the panel so phone-sized axes remain readable.
const chart = ref<SVGSVGElement>();
const width = ref(760);
watch(chart, (el, _, cleanup) => {
  if (!el) return;
  const observer = new ResizeObserver(([entry]) => {
    width.value = Math.max(220, Math.min(760, Math.round(entry.contentRect.width)));
  });
  observer.observe(el);
  cleanup(() => observer.disconnect());
});
const plotWidth = computed(() => width.value - 76);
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
    x: 62 + (Date.parse(point.at) - start) * plotWidth.value / (end - start),
    y: 161 - (point.value - low) * 145 / (high - low),
  }));
});
const series = computed(() => {
  const segments: string[][] = [];
  const gaps: { start: number; end: number; x: number; width: number }[] = [];
  const start = Date.parse(props.from), end = Date.parse(props.to);
  const scale = plotWidth.value / (end - start);
  let next = start;
  function gap(until: number) {
    if (until > next) gaps.push({ start: next, end: until, x: 62 + (next - start) * scale, width: (until - next) * scale });
  }
  coordinates.value.forEach(({ x, y }, i) => {
    const at = Date.parse(props.points[i].at);
    if (i === 0 || at > next) {
      gap(at);
      segments.push([]);
    }
    segments[segments.length - 1].push(x + "," + y);
    next = at + props.bucketMs;
  });
  gap(end);
  return { segments: segments.filter(part => part.length > 1), gaps };
});
const labels = computed(() => [domain.value.high, (domain.value.low + domain.value.high)/2, domain.value.low]);
const format = (value: number) => new Intl.NumberFormat(locale, { maximumSignificantDigits: 5 }).format(value);
</script>

<template>
  <p v-if="!points.length" class="empty">{{ tr('该时段暂无测点数据') }}</p>
  <template v-else>
    <svg ref="chart" class="fleet-chart" :viewBox="`0 0 ${width} 181`" role="img" :aria-label="tr('测点历史曲线，单位 ') + unit">
      <g v-for="(label,i) in labels" :key="i">
        <text x="58" :y="20 + 72.5 * i" text-anchor="end">{{ format(label) }}</text>
        <line x1="63" :x2="width - 14" :y1="16 + 72.5 * i" :y2="16 + 72.5 * i"/>
      </g>
      <rect v-for="gap in series.gaps" :key="gap.start" :x="gap.x" y="16" :width="gap.width" height="145">
        <title>{{ tr('无测点数据') }} · {{ new Date(gap.start).toLocaleString(locale) }} – {{ new Date(gap.end).toLocaleString(locale) }}</title>
      </rect>
      <polyline v-for="(part, i) in series.segments" :key="i" :points="part.join(' ')" />
      <circle v-for="({x,y},index) in coordinates" :key="index" :cx="x" :cy="y" r="3.2">
        <title>{{ new Date(points[index].at).toLocaleString(locale) }} · {{ format(points[index].value) }} {{ unit }}</title>
      </circle>
    </svg>
    <div class="fleet-axis muted"><time :datetime="from">{{ new Date(from).toLocaleString(locale) }}</time><time :datetime="to">{{ new Date(to).toLocaleString(locale) }}</time></div>
    <p v-if="series.gaps.length" class="muted">{{ tr('阴影区域表示该时段无测点数据') }}</p>
    <details><summary>{{ tr('查看数值') }}</summary><div class="values"><table>
      <thead><tr><th>{{ tr('时间段起点') }}</th><th>{{ tr('平均值') }} {{ unit }}</th><th>{{ tr('样本数') }}</th></tr></thead>
      <tbody><tr v-for="p in points" :key="p.at"><td>{{ new Date(p.at).toLocaleString(locale) }}</td><td>{{ format(p.value) }}</td><td>{{ p.samples }}</td></tr></tbody>
    </table></div></details>
  </template>
</template>

<style scoped>
.fleet-chart { width: 100%; max-height: 310px; }
.fleet-chart text { fill: var(--muted); font-size: 11px; }
.fleet-chart rect { fill: var(--muted); opacity: 0.18; }
.fleet-chart line { stroke: var(--border); }
.fleet-chart polyline { stroke: var(--accent); stroke-width: 2; fill: none; }
.fleet-chart circle { fill: var(--accent); }
.fleet-axis { display: flex; justify-content: space-between; gap: 8px; padding-inline-start: 7%; font-size: 12px; margin-bottom: 12px; }
.values { overflow: auto; max-height: 55dvh; }
@media (max-width: 960px) {
  .values :is(td, th) { white-space: nowrap; padding: 10px; }
  .fleet-axis time:last-child { text-align: right; }
}
</style>
