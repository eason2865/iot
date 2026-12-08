<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import type { Request } from "../../request";
import { siteDay } from "./insights";
import type { Metric } from "./types";

const props = defineProps<{
  base: string;
  api: Request;
  writable: boolean;
  metrics: Metric[];
}>();
type Reading = {
  samples: number;
  minimum: number;
  maximum: number;
  last: number;
  lastAt: string;
};
type Alarm = {
  metric: string;
  direction: string;
  threshold: number;
  opened: string;
  recovered: string;
  retired?: string;
};
type Estimate = {
  plannedKm: number;
  historyKm: number;
  startingSoc?: number;
  startingAt: string;
  finishPct?: number;
  belowReserve: boolean;
  reason: string;
};
type Report = {
  metrics: Record<string, Reading>;
  observedKm?: number;
  odometerGaps: number;
  odometerResets: number;
  socCoveredMinutes: number;
  lowSocMinutes: number;
  lowSocEpisodes: number;
  socGaps: number;
  estimate?: Estimate;
  alarms: Alarm[];
  moreAlarms: boolean;
  chatEnabled: boolean;
};
const timeZone = "Asia/Shanghai";
const today = () => siteDay(480, 0);
const date = ref(today());
const reserve = ref<number | "">(20),
  planned = ref<number | "">("");
const report = ref<Report>(),
  question = ref(""),
  answer = ref(""),
  error = ref(""),
  busy = ref(false);
const supported = computed(() =>
  props.metrics.filter(
    (m) =>
      (
        ({
          speedKmh: "km/h",
          odometerKm: "km",
          tractionBatterySocPct: "%",
          fuelLevelPct: "%",
        }) as Record<string, string>
      )[m.key] === m.unit,
  ),
);
const hasSoc = computed(() =>
  supported.value.some((m) => m.key === "tractionBatterySocPct"),
);
const format = (n: number) =>
  n.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
const stamp = (at: string) =>
  new Date(at).toLocaleString("zh-CN", { timeZone, hour12: false });
const alarmLabel = (a: Alarm) =>
  a.metric === "offline"
    ? "设备离线"
    : (props.metrics.find((m) => m.key === a.metric)?.label ?? a.metric) +
      (a.direction === "above" ? "高于 " : "低于 ") +
      a.threshold +
      (props.metrics.find((m) => m.key === a.metric)?.unit ?? "");
watch([date, reserve, planned], () => {
  report.value = undefined;
  answer.value = error.value = "";
});
watch(question, () => {
  answer.value = "";
});
async function load(ask = false) {
  if (busy.value) return;
  busy.value = true;
  error.value = answer.value = "";
  const body = {
    date: date.value,
    utcOffsetMinutes: 480,
    reservePct: reserve.value,
    plannedKm: planned.value === "" ? undefined : planned.value,
  };
  try {
    if (ask) {
      const result = await props.api<{ answer: string; evidence: Report }>(
        props.base + "/questions",
        "POST",
        { ...body, question: question.value },
      );
      report.value = result.evidence;
      answer.value = result.answer;
    } else {
      report.value = await props.api<Report>(
        props.base + "/report",
        "POST",
        body,
      );
    }
  } catch (cause) {
    error.value = (cause as Error).message;
  } finally {
    busy.value = false;
  }
}
onMounted(() => load());
</script>

<template>
  <section class="vehicle-assistant" aria-label="车辆助手">
    <h3>车辆助手</h3>
    <form class="filterbar lookup" @submit.prevent="load()">
      <label
        >日报日期（北京时间）<input
          v-model="date"
          type="date"
          required
          :max="today()"
          :disabled="busy"
      /></label>
      <template v-if="hasSoc">
        <label
          >备用电量（%）<input
            v-model.number="reserve"
            type="number"
            min="0"
            max="100"
            step="any"
            required
            :disabled="busy"
        /></label>
        <label
          >下次行程（km）<input
            v-model.number="planned"
            type="number"
            min="0"
            max="100000"
            step="any"
            placeholder="选填"
            :disabled="busy"
        /></label>
      </template>
      <button :disabled="busy">查看车辆日报</button>
    </form>
    <p v-if="busy" role="status">正在读取车辆数据…</p>
    <p v-if="error" role="alert">{{ error }}</p>
    <template v-if="report">
      <p>
        <strong
          >观测里程
          {{
            report.observedKm == null
              ? "数据不足"
              : format(report.observedKm) + " km"
          }}</strong
        >
        · 里程断档 {{ report.odometerGaps }} 次 · 里程回退
        {{ report.odometerResets }} 次
      </p>
      <div class="readings">
        <div v-for="m in supported" :key="m.key">
          <strong>{{ m.label }}</strong>
          <template v-if="report.metrics[m.key]">
            <span>{{ format(report.metrics[m.key].last) }} {{ m.unit }}</span>
            <small
              >{{ stamp(report.metrics[m.key].lastAt) }} ·
              {{ report.metrics[m.key].samples }} 次采样</small
            >
            <small
              >范围 {{ format(report.metrics[m.key].minimum) }}–{{
                format(report.metrics[m.key].maximum)
              }}
              {{ m.unit }}</small
            >
          </template>
          <span v-else>当日无读数</span>
        </div>
      </div>
      <p v-if="report.metrics.tractionBatterySocPct">
        电量连续采样覆盖 {{ format(report.socCoveredMinutes) }} 分钟，其中低于
        {{ reserve }}% 的已观测时长为
        {{ format(report.lowSocMinutes) }} 分钟，发现
        {{ report.lowSocEpisodes }} 段低电量记录、{{ report.socGaps }} 次断档。
      </p>
      <details>
        <summary>
          当日关联告警（{{ report.moreAlarms ? "50+" : report.alarms.length }}）
        </summary>
        <p v-if="!report.alarms.length">当日没有关联告警。</p>
        <ul v-else>
          <li v-for="(alarm, i) in report.alarms" :key="i">
            {{ alarmLabel(alarm) }} · {{ stamp(alarm.opened) }} 触发 ·
            {{
              alarm.retired ? stamp(alarm.retired) + " 因设备退役关闭" : alarm.recovered ? stamp(alarm.recovered) + " 恢复" : "尚未恢复"
            }}
          </li>
        </ul>
      </details>
      <div v-if="report.estimate">
        <h4>下次行程补能估算</h4>
        <p v-if="report.estimate.finishPct != null">
          行驶 {{ format(report.estimate.plannedKm) }} km 后预计剩余
          <strong>{{ format(report.estimate.finishPct) }}%</strong>，{{
            report.estimate.finishPct === 0
              ? "预计耗尽电量，建议出发前补能"
              : report.estimate.belowReserve
                ? "低于备用电量，建议出发前补能"
                : "达到备用电量要求"
          }}。
        </p>
        <p v-else>{{ report.estimate.reason }}</p>
        <small
          >近 7 天有效里程 {{ format(report.estimate.historyKm) }} km<span
            v-if="report.estimate.startingSoc != null"
          >
            · 最近实测电量 {{ format(report.estimate.startingSoc) }}%（{{
              stamp(report.estimate.startingAt)
            }}）</span
          ></small
        >
      </div>
      <form
        v-if="report.chatEnabled && writable"
        class="filterbar lookup"
        @submit.prevent="load(true)"
      >
        <label
          >向 AI 询问这辆车<input
            v-model.trim="question"
            maxlength="500"
            required
            :disabled="busy"
            placeholder="当天低电量持续了多久？"
        /></label>
        <button :disabled="busy || !question">询问车辆助手</button>
      </form>
      <p v-else-if="!report.chatEnabled" class="muted">
        配置共享语言模型后可使用车辆问答。
      </p>
      <p v-if="answer" class="answer">{{ answer }}</p>
    </template>
  </section>
</template>

<style scoped>
.vehicle-assistant {
  border-block: 1px solid var(--line);
  padding: clamp(14px, 2.5vw, 26px);
}
.readings {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 175px), 1fr));
  gap: 12px;
}
.readings > div {
  display: grid;
  align-content: start;
  gap: 4px;
  padding: 10px 12px;
  border-left: 2px solid var(--line);
}
.readings span {
  font-size: 1.15rem;
}
.vehicle-assistant details {
  margin-block: 16px;
}
.vehicle-assistant h3 {
  margin-top: 0;
}
.vehicle-assistant .answer {
  padding-left: 12px;
  border-left: 2px solid var(--muted);
}
.readings small {
  color: var(--muted);
}
.answer {
  white-space: pre-wrap;
}
</style>
