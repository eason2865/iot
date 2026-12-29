<script setup lang="ts">
import { computed } from "vue";
import { useClock } from "./useClock";
import { locale, tr } from "../../i18n.ts";
import { slotLabel, slotTime, type Run, type Review } from "./insights";

const props = defineProps<{
  result: Run;
  review?: Review;
  metricLabel: string;
  busy: boolean;
}>();
const reviewAt = computed(() => slotTime(props.result, props.result.forecast.length));
const { now } = useClock(() => reviewAt.value);
const emit = defineEmits<{ evaluate: [] }>();

const format = (v: number) =>
  v.toLocaleString(locale, { maximumFractionDigits: 3 });
function money(value: number) {
  return new Intl.NumberFormat(locale, { style: "currency", currencyDisplay: "code", currency: props.result.profile.storage!.currency }).format(value);
}
const windows = computed(() => {
  const run = props.result;
  if (!run.profile.storage) return [];
  const minutes = run.profile.intervalMinutes;
  const spans: { start: number; end: number; mode: string; energy: number }[] =
    [];
  run.powerKw.forEach((kw, slot) => {
    if (Math.abs(kw) < 1e-8) return;
    const mode = kw > 0 ? tr('放电') : tr('充电');
    const energy = (Math.abs(kw) * minutes) / 60;
    const previous = spans[spans.length - 1];
    if (previous?.end === slot && previous.mode === mode) {
      previous.end++;
      previous.energy += energy;
    } else spans.push({ start: slot, end: slot + 1, mode, energy });
  });
  return spans;
});
const paths = computed(() => {
  const r = props.result;
  const series = [
    r.forecast,
    ...(props.review ? [props.review.actual] : [r.baselineForecast]),
  ];
  const lo = Math.min(...series.flat()),
    hi = Math.max(...series.flat());
  return series.map((values) =>
    values
      .map(
        (v, i) =>
          6 +
          (i * 708) / (values.length - 1) +
          "," +
          (hi === lo ? 67 : 126 - ((v - lo) * 118) / (hi - lo)),
      )
      .join(" "),
  );
});
</script>
<template>
  <h3>{{ result.summary.date }} · {{ metricLabel }}{{ tr('预测') }}</h3>
  <p class="muted">
    {{ result.model }} · {{ result.profile.intervalMinutes }} {{ tr('分钟 · 配置 v') }}{{ result.profile.revision }} · {{ result.unit }}
  </p>
  <p v-if="result.profile.storage">
    {{ tr('相对固定峰谷计划预计增益') }}
    <strong>{{ money(result.estimatedGain) }}</strong>
  </p>
  <div v-if="result.profile.storage" class="plan-windows">
    <span v-for="span in windows" :key="span.start"
      ><b>{{ span.mode }}</b>
      {{ slotLabel(span.start, result) }}–{{
        slotLabel(span.end, result)
      }}
      · {{ format(span.energy) }} kWh</span
    >
    <span v-if="!windows.length">{{ tr('建议全天待机') }}</span>
  </div>
  <div class="legend">
    <span>{{ tr('预测') }}</span><span>{{ review ? tr('实测') : tr('基线预测') }}</span>
  </div>
  <svg
    viewBox="0 0 720 136"
    class="curve"
    role="img"
    :aria-label="metricLabel + tr('预测对比曲线')"
  >
    <polyline
      v-for="(points, i) in paths"
      :key="i"
      :points="points"
      :class="{ comparison: i === 1 }"
    />
  </svg>
  <div class="axis">
    <span v-for="i in [0, Math.floor(result.forecast.length / 2), result.forecast.length]" :key="i">{{ slotLabel(i, result) }}</span>
  </div>
  <button
    :disabled="busy || now < reviewAt"
    @click="emit('evaluate')"
  >
    {{ tr('按目标日实测复盘') }}
  </button>
  <p v-if="review">
    {{ tr('平均绝对误差') }} {{ format(review.mae) }} {{ result.unit }}{{ tr('，基线') }}
    {{ format(review.baselineMae) }} {{ result.unit
    }}<template v-if="result.profile.storage">
      {{ tr('· 计划电费') }} {{ money(review.planCost) }}{{ tr('，固定峰谷') }} {{
        money(review.fixedCost)
      }}{{ tr('，节省') }} {{ money(review.fixedCost - review.planCost) }}</template
    >
  </p>
  <details>
    <summary>{{ tr('分时预测与计划') }}</summary>
    <div class="scroll">
      <table>
        <thead>
          <tr>
            <th>{{ tr('当地时间') }}</th>
            <th>{{ tr('预测') }} {{ result.unit }}</th>
            <th>{{ tr('基线') }}</th>
            <th v-if="review">{{ tr('实测') }}</th>
            <template v-if="result.profile.storage"
              ><th>{{ tr('建议 kW（正放负充）') }}</th>
              <th>{{ tr('固定计划 kW') }}</th>
              <th>{{ tr('期末电量 %') }}</th></template
            >
          </tr>
        </thead>
        <tbody>
          <tr v-for="(v, i) in result.forecast" :key="i">
            <td>{{ slotLabel(i, result) }}</td>
            <td>{{ format(v) }}</td>
            <td>{{ format(result.baselineForecast[i]) }}</td>
            <td v-if="review">{{ format(review.actual[i]) }}</td>
            <template v-if="result.profile.storage"
              ><td>{{ format(result.powerKw[i]) }}</td>
              <td>{{ format(result.fixedPowerKw[i]) }}</td>
              <td>{{ format(result.socPct[i]) }}</td></template
            >
          </tr>
        </tbody>
      </table>
    </div>
  </details>
</template>
<style scoped>
.plan-windows {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin: 8px 0 14px;
}
.plan-windows span {
  padding: 6px 10px;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 13px;
}
.plan-windows b {
  color: var(--accent);
}

summary {
  cursor: pointer;
  font-weight: 600;
}
.curve {
  width: 100%;
  height: 145px;
  background: var(--nav);
}
.curve polyline {
  fill: none;
  stroke: var(--accent);
  stroke-width: 2;
}
.curve .comparison {
  stroke: var(--blue);
  stroke-dasharray: 5 4;
  stroke-width: 1.5;
}
.legend,
.axis {
  display: flex;
  gap: 16px;
  font-size: 12px;
  color: var(--muted);
}
.legend span:first-child,
strong {
  color: var(--accent);
}
.legend span + span {
  color: var(--blue);
}
.axis {
  justify-content: space-between;
}
.scroll {
  max-height: 350px;
  overflow: auto;
}
@media (max-width: 960px) {
  .scroll :is(td, th) { padding: 10px; white-space: nowrap; }
  .scroll :is(td, th):first-child { position: sticky; left: 0; background: var(--raised); }
}
details {
  margin: 12px 0;
}
</style>
