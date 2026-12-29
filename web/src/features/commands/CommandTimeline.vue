<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { computed } from "vue";
import type { CommandTrace } from "../../workspace";

const props = defineProps<{ trace: CommandTrace }>();
// The agent sorts spans at nanosecond precision and preserves repeated attempts.
const stages = computed(() => props.trace.stages ?? []);
const longest = computed(() => Math.max(0, ...stages.value.map((stage) => stage.durationMs)));
const countLongest = computed(() => stages.value.filter((stage) => stage.durationMs === longest.value).length);
const stateLabels: Record<string, string> = {
  ok: tr('已获取采样'),
  partial: tr('观测不完整'),
  no_data: tr('观测不完整 · 暂无采样'),
  unavailable: tr('追踪服务不可用'),
  disabled: tr('追踪未启用'),
};
const stageLabels: Record<string, string> = {
  "command.create": tr('创建命令'),
  "command.dispatch": tr('派发命令'),
  "command.kafka.publish": tr('发布到 Kafka'),
  "command.kafka.consume": tr('消费 Kafka 命令'),
  "command.mqtt.publish": tr('向 MQTT 发布命令'),
  "command.ack": tr('处理设备回执'),
  "command.expired": tr('下发有效期已过'),
  "command.timeout": tr('记录命令超时'),
  "command.requeued": tr('重新排队'),
  "command.failed": tr('记录失败'),
};
const timestamp = new Intl.DateTimeFormat(locale, {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit",
  minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3, hour12: false,
});
const duration = new Intl.NumberFormat(locale, { maximumSignificantDigits: 4 });
</script>

<template>
  <div class="command-timeline">
    <div class="trace-heading">
      <h3>{{ tr('命令时间线') }}</h3>
      <span class="trace-state" :data-state="trace.state">{{ stateLabels[trace.state] || trace.state }}</span>
    </div>
    <ol v-if="stages.length" :aria-label="tr('按开始时间排列的已观测阶段')">
      <li v-for="(stage, index) in stages" :key="index" :class="{ latest: index === stages.length - 1 }">
        <div class="trace-stage">
          <strong>{{ stageLabels[stage.name] || stage.name }}</strong>
          <span v-if="index === stages.length - 1" class="trace-tag">{{ tr('最后观测') }}</span>
          <span v-if="stage.status === 'error'" class="trace-error">{{ tr('阶段报错') }}</span>
        </div>
        <div class="trace-latency">
          <span>{{ duration.format(stage.durationMs) }} ms</span>
          <small v-if="longest > 0 && stage.durationMs === longest">{{ countLongest > 1 ? tr('并列最长') : tr('耗时最长') }}</small>
        </div>
        <div class="trace-meta"><code>{{ stage.name }}</code><time :datetime="stage.start">{{ timestamp.format(new Date(stage.start)) }}</time></div>
      </li>
    </ol>
    <p v-else>{{ tr('本次诊断没有可展示的阶段，命令结果见上方诊断结论。') }}</p>
  </div>
</template>

<style scoped>
.command-timeline { margin: 20px 0; color: var(--ink); }
.trace-heading, .trace-stage, .trace-meta { display: flex; align-items: baseline; flex-wrap: wrap; gap: 5px 10px; }
.trace-heading { align-items: center; margin-bottom: 12px; }
.trace-heading h3 { margin: 0; }
.trace-state, .trace-tag, .trace-error { font-size: 12px; border-radius: 5px; padding: 2px 7px; }
.trace-state { background: var(--raised); color: var(--muted); }
.trace-state[data-state="partial"], .trace-state[data-state="unavailable"] { background: var(--warning-wash); color: var(--amber); }
.trace-tag { color: var(--accent); background: var(--accent-wash); }
.trace-error { color: var(--rose); background: var(--error-wash); }
.command-timeline ol { list-style: none; margin: 0; padding: 0; }
.command-timeline li { position: relative; display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 3px 12px; padding: 4px 0 16px 22px; }
.command-timeline li::before { content: ""; position: absolute; left: 3px; top: 14px; bottom: -14px; width: 2px; background: var(--border); }
.command-timeline li:last-child::before { display: none; }
.command-timeline li::after { content: ""; position: absolute; left: 0; top: 11px; width: 8px; height: 8px; border-radius: 50%; background: #99aac1; }
.command-timeline li.latest::after { background: var(--accent); }
.trace-meta { grid-column: 1; color: var(--muted); font-size: 12px; overflow-wrap: anywhere; }
.trace-meta code { color: inherit; }
.trace-latency { grid-column: 2; grid-row: 1 / span 2; text-align: end; font-variant-numeric: tabular-nums; }
.trace-latency small { display: block; color: var(--amber); }
.command-timeline p { color: var(--muted); font-size: 13px; }
</style>
