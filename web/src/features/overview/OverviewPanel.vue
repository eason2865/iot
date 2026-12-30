<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { locale, tr } from "../../i18n.ts";
import RecordButton from "../../RecordButton.vue";
import { computed, ref } from "vue";
import {
  Activity,
  ArrowRight,
  Clock3,
  Cpu,
  ListChecks,
  Radio,
  Send,
  TriangleAlert,
} from "@lucide/vue";
import ServiceMonitor from "../operations/ServiceMonitor.vue";
import { commandLabel, type CommandRecord, type Overview, type Monitoring } from "../../workspace";
const props = defineProps<{
  summary?: Overview;
  commands?: CommandRecord[];
  showCommands: boolean;
  showDevices: boolean;
  commandsError: string;
  monitor?: Monitoring;
  monitorError: string;
  platform: boolean;
}>();
const emit = defineEmits<{
  navigate: [section: string, id?: string, status?: string];
}>();
const hours = ref(24);
const cards = computed(() => props.summary ? [
  {
    label: tr('已注册设备'),
    value: props.summary.deviceCount,
    icon: Cpu,
    detail: tr('当前租户'),
    tone: "mint",
    section: props.showDevices ? "devices" : undefined,
  },
  {
    label: tr('遥测上报'),
    value: props.summary.hourlyTelemetry.reduce((a, b) => a + b, 0),
    icon: Radio,
    detail: tr('近 24 小时 · 条'),
    tone: "blue",
  },
  {
    label: tr('已创建命令'),
    value: props.summary.commandCount,
    icon: Send,
    detail: tr('近 24 小时 · 条'),
    tone: "violet",
    section: props.showCommands ? "commands" : undefined,
  },
  {
    label: tr('异常命令'),
    value: props.summary.unsuccessfulCommands,
    icon: TriangleAlert,
    detail: tr('失败、超时或过期 · 近 24 小时'),
    tone: "amber",
  },
] : []);
const values = computed(() =>
  props.summary?.hourlyTelemetry.slice(-hours.value) ?? [],
);
const top = computed(() =>
  Math.max(2, Math.ceil(Math.max(...values.value) / 2) * 2),
);
const fmt = (start: string, offset: number) =>
  new Date(
    Date.parse(start) + offset * 3600000,
  ).toLocaleTimeString(locale, {
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
</script>
<template>
  <div v-if="summary" class="scores">
    <article v-for="c in cards" :key="c.label" class="score" :class="c.tone">
      <div class="score-label">
        <span>{{ c.label }}</span
        ><span class="tile-icon"
          ><component :is="c.icon"
        /></span>
      </div>
      <div class="score-value">{{ c.value.toLocaleString(locale) }}</div>
      <div class="score-foot">
        <span>{{ c.detail }}</span
        ><button
          v-if="c.section"
          class="mini-link"
          :aria-label="tr('查看') + c.label"
          @click="emit('navigate', c.section)"
        >
          <ArrowRight />
        </button>
      </div>
    </article>
  </div>
  <div v-if="summary || platform" class="overview-layout" :class="{ single: !platform || !summary }">
    <section v-if="summary" class="trend-panel">
      <div class="panel-heading">
        <div class="panel-title">
          <Activity />
          <h2>{{ tr('遥测流量') }}</h2>
        </div>
        <div class="segments" :aria-label="tr('图表时间范围')">
          <button
            v-for="n in [6, 12, 24]"
            :key="n"
            :aria-pressed="hours === n"
            @click="hours = n"
          >
            {{ n }}h
          </button>
        </div>
      </div>
      <div class="chart-meta">
        <span class="legend-dot"></span>{{ tr('接收记录') }}
        <span class="muted">{{ tr('· 条 / 小时') }}</span>
      </div>
      <div class="chart">
        <div class="y-axis">
          <span>{{ top }}</span
          ><span>{{ top / 2 }}</span
          ><span>0</span>
        </div>
        <div
          class="plot"
          role="img"
          :aria-label="
            tr('近 ') +
            hours +
            tr(' 小时遥测上报 ') +
            values.reduce((a, b) => a + b, 0) +
            tr(' 条')
          "
        >
          <div
            v-for="(v, i) in values"
            :key="i"
            class="bar-slot"
            :title="fmt(summary.windowStart, 24 - hours + i) + tr(' 起：') + v + tr(' 条')"
          >
            <div class="bar" :style="{ height: (100 * v) / top + '%' }"></div>
          </div>
          <span v-if="values.every((v) => v === 0)" class="plot-empty"
            >{{ tr('此时段暂无遥测上报') }}</span
          >
        </div>
      </div>
      <div class="x-axis">
        <span>{{ fmt(summary.windowStart, 24 - hours) }}</span
        ><span>{{ fmt(summary.windowStart, 24 - hours / 2) }}</span
        ><span>{{ fmt(summary.windowStart, 24) }}</span>
      </div>
    </section>
    <ServiceMonitor
      v-if="platform"
      compact
      :data="monitor"
      :error="monitorError"
      @open="emit('navigate', 'monitoring')"
    />
  </div>
  <section v-if="showCommands" class="recent">
    <div class="panel-heading">
      <div class="panel-title">
        <ListChecks />
        <h2>{{ tr('最近命令') }}</h2>
      </div>
      <button class="text-action" @click="emit('navigate', 'commands')">
        {{ tr('查看全部') }} <ArrowRight />
      </button>
    </div>
    <p v-if="commandsError" role="status">{{ commandsError }}</p>
    <p v-else-if="!commands" role="status">{{ tr('正在读取…') }}</p>
    <RecordTable v-else-if="commands.length">
      <thead>
        <tr>
          <th>{{ tr('命令 ID') }}</th>
          <th>{{ tr('设备') }}</th>
          <th>{{ tr('状态') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="c in commands" :key="c.id">
          <td>
            <RecordButton @click="emit('navigate', 'commands', c.id)">
              {{ c.id }}
            </RecordButton>
          </td>
          <td>{{ c.deviceId }}</td>
          <td>
            <span class="pill" :data-state="c.status">{{
              commandLabel(c)
            }}</span>
          </td>
        </tr>
      </tbody>
    </RecordTable>
    <div v-else class="empty compact-empty"><Clock3 />{{ tr('当前租户尚无命令记录') }}</div>
  </section>
</template>
