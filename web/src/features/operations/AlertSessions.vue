<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { can } from "../../permissions";
import { stamp, type Grant } from "../../workspace";
import { tr } from "../../i18n.ts";
import ActionConfirmation, { type ActionPreview } from "./ActionConfirmation.vue";
import type { Request } from "../../request";
import RecordButton from "../../RecordButton.vue";
import { ArrowUp, Bot, ChevronRight, FileText, MessageSquare, X } from "@lucide/vue";
import { computed, nextTick, ref } from "vue";

export type AlertRecord = {
  id: string;
  title: string;
  service: string;
  stage?: string;
  at: string;
  status: string;
  rule: string;
  report: {
    evidence: { start: string; end: string; measure: string; metric: string; traces: string };
    modelStatus: string;
    advice?: string;
  } | null;
  delivery: "console" | "pending" | "delivered" | "exhausted" | "unknown";
  pendingChannels: string[];
};
const deliveryLabel = { console: tr('仅控制台'), pending: tr('等待投递'), delivered: tr('全部已送达'), exhausted: tr('重试已耗尽'), unknown: tr('处理结果未确认') };
type Letter = { ref: { cluster: string; topic: string; partition: number; offset: string; digest: string }; stage: string; at: string; writtenAt: string; source: string; device?: string; sourcePartition: number; sourceOffset: string; replayable: boolean; impact: string; reason?: string };
type ToolResponse = { answer: string; observed?: boolean; preview?: ActionPreview; records?: Letter[] };
type Message = { role: "user" | "assistant"; content: string; observed?: boolean; preview?: ActionPreview; outcome?: string; records?: Letter[] };
const props = defineProps<{
  alerts: AlertRecord[];
  tenant: string;
  grant?: Grant;
  api: Request;
}>();
const previewPermission = { command: "command:send", interval: "shadow:update", replay: "dlq:replay" } as const;
const query = ref(""),
  state = ref("");
const visible = computed(() =>
  props.alerts.filter(
    (a) =>
      (!state.value || a.status === state.value) &&
      [a.title, a.service, a.stage].some((x) =>
        x?.toLowerCase().includes(query.value.trim().toLowerCase()),
      ),
  ),
);
const dialog = ref<HTMLDialogElement>();
const selected = ref<AlertRecord>();
const turns = ref<Message[]>([]);
const question = ref("");
const error = ref("");
const pending = ref("");
const transcript = ref<HTMLElement>();
let generation = 0;

const report = computed(() => {
  const item = selected.value?.report;
  if (!item) return { evidence: "", advice: "", window: "", summary: "" };
  const { start, end, measure, metric, traces } = item.evidence;
  const utc = (stamp: string) => new Date(stamp).toISOString().slice(0, 19).replace("T", " ");
  const window = utc(start) + tr(' 至 ') + utc(end) + " (UTC)";
  const summary = measure + "：" + metric + "；Tempo：" + traces;
  const model = item.modelStatus === "ok" ? "" : item.modelStatus === "disabled" ? tr('\n模型：未配置') : tr('\n模型：暂不可用');
  const evidence = tr('窗口：') + window + "\nPrometheus · " + measure + "：" + metric + "\nTempo：" + traces + model;
  return { evidence, advice: item.advice, window, summary };
});
const prompts = computed(() => [
  selected.value?.rule.startsWith("iot-dlq-") ? tr('怎么定位这条原始消息？') : tr('哪些证据可以解释这条告警？'),
  tr('查询这条告警时间窗的指标和错误链路'),
]);

function reset() {
  generation++;
  turns.value = [];
  question.value = "";
  error.value = "";
  pending.value = "";
}
async function open(item: AlertRecord) {
  reset();
  selected.value = item;
  await nextTick();
  dialog.value?.showModal();
}
function closeSession() {
  reset();
  selected.value = undefined;
}
async function scrollToLatest() {
  await nextTick();
  if (transcript.value) transcript.value.scrollTop = transcript.value.scrollHeight;
}
async function ask(text = question.value, endpoint = "messages", record?: Letter) {
  const item = selected.value;
  const content = text.trim();
  if (!props.grant || !item || (!item.report && endpoint === "messages") || pending.value || !content) return;
  const version = generation;
  const message: Message = { role: "user", content };
  const messages = [...turns.value.slice(-8), message].map(({role, content, outcome}) => ({role, content: Array.from(outcome ? content + "\n" + outcome : content).slice(0, 4096).join("")}));
  pending.value = content;
  question.value = "";
  error.value = "";
  void scrollToLatest();
  try {
    const result = await props.api<ToolResponse>(
      `/tenants/${encodeURIComponent(props.tenant)}/alerts/${encodeURIComponent(item.id)}/${endpoint}`,
      endpoint === "messages" || record ? "POST" : "GET", endpoint === "messages" ? { messages } : record?.ref,
    );
    if (generation !== version) return;
    turns.value.push(message, { role: "assistant", content: result.answer, observed: result.observed, preview: result.preview, records: result.records });
  } catch (e) {
    if (version !== generation) return;
    error.value = e instanceof Error ? e.message : tr('追问失败，请重试');
    if (endpoint === "messages") question.value = content;
  } finally {
    if (version === generation) {
      pending.value = "";
      await scrollToLatest();
    }
  }
}
function onEnter(event: KeyboardEvent) {
  if (event.shiftKey || event.isComposing || event.keyCode === 229) return;
  event.preventDefault();
  void ask();
}
</script>

<template>
  <div class="filterbar lookup">
    <label
      >{{ tr('搜索告警') }}<input
        type="search"
        v-model="query"
        :placeholder="tr('告警、服务或阶段')" /></label
    ><label
      >{{ tr('事件状态') }}<select v-model="state">
        <option value="">{{ tr('全部状态') }}</option>
        <option value="firing">{{ tr('触发') }}</option>
        <option value="resolved">{{ tr('恢复') }}</option>
      </select></label
    >
  </div>
  <section class="grid">
    <RecordTable v-if="visible.length">
      <thead>
        <tr>
          <th>{{ tr('告警') }}</th>
          <th>{{ tr('服务') }}</th>
          <th>{{ tr('事件时间') }}</th>
          <th>{{ tr('状态') }}</th><th>{{ tr('报告投递') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in visible" :key="item.id">
          <td>
            <RecordButton aria-haspopup="dialog" @click="open(item)"
              ><template #icon><MessageSquare /></template
              >{{ item.title }}</RecordButton
            >
          </td>
          <td>{{ item.service }}</td>
          <td>
            {{ stamp(item.at) }}
          </td>
          <td>{{ item.status === "resolved" ? tr('恢复') : tr('触发') }}</td>
          <td>{{ deliveryLabel[item.delivery] }}</td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-else class="empty">
      {{ alerts.length ? tr('没有匹配的告警') : tr('暂无平台告警') }}
    </p>
  </section>
  <dialog ref="dialog" class="chat-drawer" aria-labelledby="alert-title" @close="closeSession">
    <template v-if="selected">
      <div class="chat-context">
        <div class="context-heading">
          <span class="event-state" :class="{ resolved: selected.status === 'resolved' }">
            {{ selected.status === "resolved" ? tr('恢复') : tr('触发') }}
          </span>
          <h2 id="alert-title">{{ selected.title }}</h2>
          <button type="button" class="icon-button" autofocus :aria-label="tr('关闭会话')" @click="dialog?.close()"><X /></button>
        </div>
        <div class="scope"><template v-if="grant">{{ tr('操作租户') }} {{ tenant }} · </template>{{ selected.service }}<span v-if="selected.stage"> / {{ selected.stage }}</span></div>
        <div class="context-time">
          {{ report.window ? tr('取证窗口') : tr('事件时间') }} · {{ report.window || stamp(selected.at) }}
        </div>
      </div>

      <div ref="transcript" class="chat-history">
        <article class="initial-report">
          <h3><FileText aria-hidden="true" />{{ tr('告警摘要') }}</h3>
          <p v-if="selected.pendingChannels?.length">{{ tr('未确认渠道 ·') }} {{ selected.pendingChannels.join("、") }}（{{ deliveryLabel[selected.delivery] }}）</p>
          <p>{{ report.summary || tr('正在取证，稍后刷新告警列表可查看报告。') }}</p>
          <div v-if="grant" class="suggestions tools">
            <button type="button" :disabled="!!pending" @click="ask(tr('查看相关日志'), 'logs')">{{ tr('查看相关日志') }}</button>
            <button v-if="['iot-pipeline','device-worker','telemetry-ingestor'].includes(selected.service)" type="button" :disabled="!!pending" @click="ask(tr('检查死信'), 'dead-letters')">{{ tr('检查死信') }}</button>
          </div>
          <details v-if="report.evidence">
            <summary>{{ tr('查看证据') }}</summary><pre>{{ report.evidence }}</pre>
          </details>
          <details v-if="report.advice">
            <summary>{{ tr('模型建议（待核实）') }}</summary><p>{{ report.advice }}</p>
          </details>
        </article>
        <div class="conversation" role="log" :aria-label="tr('告警问答')">
          <div v-for="(turn, index) in turns" :key="index" class="turn" :class="turn.role">
            <div class="speaker"><Bot v-if="turn.role === 'assistant'" aria-hidden="true" />{{ turn.role === "user" ? tr('你') : turn.preview ? tr('操作预览') : turn.observed ? tr('工具查询结果') : tr('运维助手 · 待核实') }}</div>
            <p>{{ turn.content }}</p>
            <details v-for="row in turn.records" :key="row.ref.digest + ':' + row.ref.partition + ':' + row.ref.offset" class="letter">
              <summary>{{ row.stage }} {{ tr('· 分区') }} {{ row.ref.partition }} {{ tr('/ 偏移') }} {{ row.ref.offset }}</summary>
              <div>{{ tr('写入死信') }} {{ stamp(row.writtenAt) }}</div>
              <div>{{ tr('原始错误') }} {{ stamp(row.at) }} · {{ row.device || tr('租户未识别') }}</div>
              <div>{{ tr('来源') }} {{ row.source }}<span v-if="!row.source.includes('/')"> · {{ row.sourcePartition }} / {{ row.sourceOffset }}</span></div>
              <div v-if="row.reason">{{ row.reason }}</div><p>{{ row.impact }}</p>
              <button v-if="row.replayable && can(grant, 'dlq:replay')" :disabled="!!pending" type="button" @click="ask(tr('预览重放 · 分区 ') + row.ref.partition + tr(' / 偏移 ') + row.ref.offset, 'replay-previews', row)">{{ tr('预览单条重放') }}</button>
            </details>
            <ActionConfirmation v-if="turn.preview && turn.preview.tenant === tenant && can(grant, previewPermission[turn.preview.kind])" :preview="turn.preview" :alert-id="selected.id" :api="api" @outcome="turn.outcome = $event" />
          </div>
          <template v-if="pending">
            <div class="turn user"><div class="speaker">{{ tr('你') }}</div><p>{{ pending }}</p></div>
            <div class="speaker"><Bot aria-hidden="true" />{{ tr('运维助手正在分析…') }}</div>
          </template>
        </div>
      </div>

      <form v-if="grant" class="chat-compose" @submit.prevent="ask()">
        <div v-if="report.evidence && !turns.length && !pending && !question" class="suggestions">
          <button v-for="prompt in prompts" :key="prompt" type="button" @click="ask(prompt)">
            {{ prompt }}<ChevronRight aria-hidden="true" />
          </button>
        </div>
        <p v-if="error" role="alert" class="error">{{ error }}</p>
        <div class="composer">
          <textarea v-model="question" :aria-label="tr('就这条告警追问')" :placeholder="tr('追问告警，或输入设备 ID、指令名称和参数…')"
            rows="2" maxlength="600" :readonly="!!pending" :disabled="!report.evidence"
            @keydown.enter="onEnter"></textarea>
          <button class="primary" :aria-label="tr('发送')" :disabled="!!pending || !question.trim() || !report.evidence"><ArrowUp aria-hidden="true" /></button>
        </div>
      </form>
    </template>
  </dialog>
</template>

<style scoped>
.chat-drawer {
  position: fixed; inset: 0 0 0 auto; margin: 0; padding: 0;
  width: min(600px, 92vw); max-width: 100%; height: 100dvh; max-height: 100dvh;
  border: 0; border-left: 1px solid var(--line); border-radius: 14px 0 0 14px;
  color: var(--ink); background: var(--canvas); box-shadow: -16px 0 60px #02081066;
  overflow: hidden;
}
.chat-drawer[open] { display: grid; grid-template-columns: minmax(0, 1fr); grid-template-rows: auto minmax(0, 1fr) auto; }
.chat-drawer::backdrop { background: #03081075; }
.chat-context, .chat-compose { background: var(--panel); padding: 16px 20px; }
.chat-context { border-bottom: 1px solid var(--border); }
.context-heading, .speaker, .initial-report h3, .suggestions { display: flex; align-items: center; gap: 8px; }
.context-heading h2 { font-size: 18px; min-width: 0; }
.context-heading button { flex: none; margin-left: auto; }
.event-state { flex: none; font-size: 12px; padding: 2px 8px; border-radius: 5px; color: var(--amber); background: var(--warning-wash); }
.event-state.resolved { color: var(--success); background: var(--accent-wash); }
.scope { margin-top: 7px; font-family: ui-monospace, monospace; color: var(--soft); overflow-wrap: anywhere; }
.context-time, .speaker { font-size: 12px; color: var(--muted); }
.chat-history { min-height: 0; overflow: auto; overscroll-behavior: contain; padding: 20px; }
.initial-report { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }
.initial-report h3 { margin: 0; font-size: 14px; }
.initial-report h3 svg, .speaker svg { width: 16px; height: 16px; color: var(--accent); }
.chat-history p, .chat-history pre { white-space: pre-wrap; overflow-wrap: anywhere; }
.initial-report p { margin: 8px 0; }
.initial-report details { margin-top: 10px; border-top: 1px solid var(--border); padding-top: 8px; }
.initial-report summary { cursor: pointer; color: var(--soft); font-size: 13px; }
.initial-report pre { margin-bottom: 0; font-size: 12px; }
.tools { margin-top: 10px; }
.letter { margin: 8px 0; padding: 8px; border: 1px solid var(--line); border-radius: 8px; font-size: 13px; }
.letter summary { cursor: pointer; }
.conversation { display: grid; gap: 16px; }
.conversation:not(:empty) { margin-top: 18px; }
.turn { max-width: 94%; min-width: 0; justify-self: start; }
.turn p { margin: 4px 0 0; padding: 9px 13px; border-radius: 3px 12px 12px; background: var(--raised); }
.turn.user { justify-self: end; }
.user .speaker { justify-content: end; }
.user p { background: var(--accent-wash); border-radius: 12px 3px 12px 12px; }
.chat-compose { border-top: 1px solid var(--border); padding-bottom: max(14px, env(safe-area-inset-bottom)); }
.suggestions { flex-wrap: wrap; margin-bottom: 9px; }
.suggestions button { display: inline-flex; align-items: center; gap: 2px; padding: 4px 8px; color: var(--soft); font-size: 12px; }
.suggestions svg { width: 12px; height: 12px; }
.composer { display: flex; gap: 8px; align-items: flex-end; background: var(--canvas); border: 1px solid var(--line); border-radius: 10px; padding: 8px; }
.composer:focus-within { border-color: var(--accent); }
.composer textarea { flex: 1; min-width: 0; resize: none; background: transparent; border: 0; outline: 0; padding: 3px; }
.composer button { display: grid; place-items: center; width: 32px; height: 32px; padding: 0; }
@media (max-width: 600px) {
  .chat-drawer { width: 100%; border: 0; border-radius: 0; }
  .chat-context, .chat-compose, .chat-history { padding-inline: 14px; }
  .composer button, .context-heading button { width: 44px; }
}
@media (max-width: 960px) {
  .chat-context { max-height: 25dvh; overflow: auto; }
  .suggestions { flex-wrap: nowrap; overflow-x: auto; }
  .suggestions button { flex: none; }
  .chat-compose { max-height: 42dvh; overflow: auto; }
}
@media (max-height: 500px) {
  .chat-context, .chat-compose { padding-block: 6px; }
}
</style>
