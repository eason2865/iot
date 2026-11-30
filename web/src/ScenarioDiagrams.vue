<script setup lang="ts">
import {
  Activity, ArrowRight, BellRing, Cable, ChartNoAxesCombined, CheckCheck,
  Cpu, Database, Expand, FileChartColumn, GitBranch, Layers3, Network,
  PanelsTopLeft, Pause, Play, Radio, Router, Send, Server, Workflow, X,
} from "@lucide/vue";
import { computed, onMounted, onUnmounted, ref, useId } from "vue";

type Lane = { title: string; steps: [name: keyof typeof nodes, detail: string][] };
const diagrams = {
  上行遥测: [
    { title: "设备接入", steps: [
      ["设备", "发布租户遥测"], ["EMQX", "MQTT 消息"],
      ["telemetry-ingestor", "校验身份与消息"], ["PostgreSQL", "记录遥测收件"],
    ] },
    { title: "异步写入", steps: [
      ["telemetry-ingestor", "发布遥测事件"], ["Kafka", "iot.telemetry"],
      ["device-worker", "消费并处理遥测"], ["PostgreSQL / TDengine", "业务记录与时序数据"],
    ] },
  ],
  下行命令: [
    { title: "创建与派发", steps: [
      ["management-api", "受理租户命令"], ["iot-core", "写入 PostgreSQL，领取派发租约"],
      ["Kafka", "iot.command"],
    ] },
    { title: "设备执行", steps: [
      ["device-worker", "消费命令"], ["EMQX", "投递 MQTT 消息"], ["设备", "按命令 ID 执行"],
    ] },
    { title: "设备回执", steps: [
      ["设备", "发布 ACK"], ["EMQX", "转发回执"], ["device-worker", "处理执行结果"], ["PostgreSQL", "记录状态与审计"],
    ] },
  ],
  告警分析: [
    { title: "原始通知", steps: [
      ["Grafana", "规则触发或恢复"], ["钉钉", "按联系人配置直发"],
    ] },
    { title: "异步取证", steps: [
      ["Grafana", "发送 Webhook"], ["ops-agent", "接收受支持的告警"], ["PostgreSQL", "独立告警队列"],
    ] },
    { title: "分析报告", steps: [
      ["ops-agent", "领取队列任务"], ["指标与链路", "查询 Prometheus、Tempo"],
      ["告警报告", "保存证据，可选模型建议"], ["控制台 / 钉钉", "按配置查看或接收补充分析"],
    ] },
  ],
} satisfies Record<string, Lane[]>;

type Scenario = keyof typeof diagrams;
const scenarioIcons = { 上行遥测: Radio, 下行命令: Send, 告警分析: BellRing };
const laneIcons: Record<string, typeof Network> = {
  设备接入: Cable, 异步写入: Database, 创建与派发: GitBranch,
  设备执行: Cpu, 设备回执: CheckCheck, 原始通知: BellRing,
  异步取证: Activity, 分析报告: FileChartColumn,
};
const nodes = {
  设备: [Cpu, "device"], EMQX: [Radio, "transport"], Kafka: [Layers3, "transport"],
  "telemetry-ingestor": [Router, "service"], "device-worker": [Server, "service"],
  "management-api": [Network, "service"], "iot-core": [Cpu, "service"],
  PostgreSQL: [Database, "storage"], "PostgreSQL / TDengine": [Database, "storage"],
  Grafana: [ChartNoAxesCombined, "observe"], "ops-agent": [Workflow, "service"],
  指标与链路: [Activity, "observe"], 告警报告: [FileChartColumn, "observe"],
  钉钉: [Send, "channel"], "控制台 / 钉钉": [PanelsTopLeft, "channel"],
} as const;
const active = ref<Scenario>("上行遥测");
const lanes = computed(() => diagrams[active.value]);
const dialog = ref<HTMLDialogElement>();
const titleId = useId();
const opened = ref(false);
const playing = ref(false);
const cursor = ref({ lane: 0, step: 0 });
const motion = window.matchMedia("(prefers-reduced-motion: reduce)");

function openDiagram() {
  cursor.value = { lane: 0, step: 0 };
  playing.value = !motion.matches;
  opened.value = true;
  dialog.value?.showModal();
}
function selectScenario(name: Scenario) {
  if (active.value === name) return;
  cursor.value = { lane: 0, step: 0 };
  active.value = name;
}
function nextHop() {
  if (!opened.value) return;
  const { lane, step } = cursor.value;
  cursor.value = step + 1 < lanes.value[lane].steps.length
    ? { lane, step: step + 1 }
    : { lane: (lane + 1) % lanes.value.length, step: 0 };
}
function syncMotion(event: MediaQueryListEvent) {
  if (event.matches) playing.value = false;
}
onMounted(() => motion.addEventListener("change", syncMotion));
onUnmounted(() => motion.removeEventListener("change", syncMotion));
</script>

<template>
  <div class="scenario-entry">
    <button type="button" class="row-action" aria-haspopup="dialog" @click="openDiagram">
      <Network aria-hidden="true" />查看场景链路图<Expand aria-hidden="true" />
    </button>
  </div>
  <dialog ref="dialog" class="scenario-dialog" :aria-labelledby="titleId" @close="opened = false">
    <div class="scenario-heading">
      <span class="diagram-symbol" aria-hidden="true"><Workflow /></span>
      <h2 :id="titleId">场景链路图</h2>
      <button type="button" class="playback" :aria-label="playing ? '暂停流转演示' : '播放流转演示'" @click="playing = !playing">
        <component :is="playing ? Pause : Play" aria-hidden="true" />{{ playing ? "暂停演示" : "播放演示" }}
      </button>
      <button type="button" class="icon-button" aria-label="关闭链路图" @click="dialog?.close()"><X /></button>
    </div>
    <div class="diagram-body">
      <div class="scenario-switch" role="group" aria-label="选择链路场景">
        <button v-for="(_, name) in diagrams" :key="name" type="button"
          :aria-pressed="active === name" @click="selectScenario(name)">
          <component :is="scenarioIcons[name]" aria-hidden="true" />{{ name }}
        </button>
      </div>
      <figure :key="active" :class="{ paused: !playing }" :aria-label="active + '架构示意'">
        <div v-for="(lane, laneIndex) in lanes" :key="lane.title" class="flow-lane">
          <h3><component :is="laneIcons[lane.title]" aria-hidden="true" />{{ lane.title }}</h3>
          <ol>
            <li v-for="([name, detail], index) in lane.steps" :key="name"
              :class="{ current: opened && cursor.lane === laneIndex && cursor.step === index }">
              <div class="flow-node" :data-kind="nodes[name][1]">
                <span class="node-symbol"><component :is="nodes[name][0]" aria-hidden="true" /></span>
                <strong>{{ name }}</strong><small>{{ detail }}</small>
                <span v-if="opened && cursor.lane === laneIndex && cursor.step === index" class="hop-progress"
                  aria-hidden="true" @animationend.self="nextHop" />
              </div>
              <span v-if="index < lane.steps.length - 1" class="wire" aria-hidden="true"><ArrowRight /></span>
            </li>
          </ol>
        </div>
        <figcaption>流转演示 · 实时抓取状态见平台监控</figcaption>
      </figure>
    </div>
  </dialog>
</template>

<style scoped>
.scenario-entry { margin-top: 14px; }
.scenario-dialog {
  width: min(1080px, calc(100% - 24px));
  max-height: 90dvh;
  padding: 0;
  border: 1px solid #3a5369;
  border-radius: 16px;
  background: var(--panel);
  color: var(--ink);
  box-shadow: 0 28px 100px #010509b3;
}
.scenario-dialog::backdrop { background: var(--veil); backdrop-filter: blur(3px); }
.scenario-heading {
  display: flex; align-items: center; gap: 14px; padding: 19px 24px;
  border-bottom: 1px solid var(--line);
  background: radial-gradient(ellipse at 87% 125%, #24405299, transparent 45%),
    linear-gradient(110deg, #193b42, #17293a 49%, #162230);
}
.scenario-heading h2 { font-size: clamp(19px, 2.2vw, 26px); letter-spacing: -.035em; }
.diagram-symbol, .node-symbol { display: inline-grid; place-items: center; }
.diagram-symbol {
  width: 40px; height: 40px; border: 1px solid #55c9bd77;
  border-radius: 11px; background: #183b40; color: var(--accent);
}
.diagram-symbol svg { width: 22px; }
.scenario-heading .playback {
  margin-left: auto; display: inline-flex; align-items: center; gap: 5px;
  font-size: 12px; border-color: var(--line); background: var(--panel); color: var(--soft);
}
.playback svg:first-child { width: 13px; height: 13px; margin: 0; }
.scenario-heading .icon-button { width: 32px; height: 32px; color: var(--soft); }
.diagram-body { display: grid; grid-template-columns: 142px minmax(0, 1fr); }
.scenario-switch { padding: 20px 9px; background: var(--nav); border-right: 1px solid var(--border); }
.scenario-switch button {
  display: flex; align-items: center; gap: 9px; width: 100%; padding: 11px;
  margin-bottom: 4px; border: 1px solid transparent; color: var(--muted); background: transparent;
}
.scenario-switch button svg:first-child { margin: 0; flex: none; }
.scenario-switch button:hover { color: var(--ink); background: var(--raised); }
.scenario-switch button[aria-pressed="true"] {
  border-color: #31575d; background: var(--accent-wash); color: var(--accent);
}
.scenario-dialog figure {
  margin: 0; padding: 4px clamp(14px, 2.2vw, 28px) 16px;
  background: radial-gradient(#748faa32 .85px, transparent 1px) 0 0 / 15px 15px, var(--canvas);
}
.flow-lane { padding: 18px 0 6px; }
.flow-lane h3 {
  margin: 0 0 11px; display: flex; align-items: center; gap: 7px;
  font-size: 14px; color: var(--soft);
}
.flow-lane h3 svg { width: 16px; height: 16px; color: var(--muted); }
.flow-lane h3::after { content: ""; flex: 1; height: 1px; background: linear-gradient(90deg, var(--line), transparent); }
.flow-lane ol { list-style: none; margin: 0; padding: 0; display: flex; }
.flow-lane li { display: flex; position: relative; flex: 1; min-width: 0; }
.flow-lane li:not(:last-child) { margin-right: 22px; }
.flow-node {
  --tone: var(--accent);
  width: 100%; display: grid; align-content: start; position: relative;
  padding: 13px; border-radius: 10px; overflow-wrap: anywhere;
  border: 1px solid color-mix(in srgb, var(--tone) 32%, var(--border));
  background: linear-gradient(135deg, color-mix(in srgb, var(--tone) 12%, var(--panel)), var(--panel) 80%);
}
.flow-node[data-kind="service"] { --tone: var(--blue); }
.flow-node[data-kind="transport"] { --tone: var(--violet); }
.flow-node[data-kind="storage"] { --tone: var(--amber); }
.flow-node[data-kind="observe"] { --tone: #ffadbd; }
.flow-node[data-kind="channel"] { --tone: var(--success); }
.node-symbol { width: 30px; height: 30px; margin-bottom: 9px; border-radius: 7px; background: color-mix(in srgb, var(--tone) 13%, var(--panel)); color: var(--tone); }
.node-symbol svg { width: 18px; height: 18px; }
.flow-node strong { font-size: 14px; line-height: 1.35; }
.flow-node small, figcaption { color: var(--muted); font-size: 12px; }
.flow-node small { margin-top: 3px; }
.wire { position: absolute; top: 50%; left: 100%; width: 22px; height: 2px; color: #70b4b8; background: currentColor; }
.wire svg { position: absolute; width: 12px; height: 12px; top: -5px; right: -1px; }
.flow-lane .current .flow-node {
  border-color: var(--tone);
  box-shadow: inset 0 0 18px color-mix(in srgb, var(--tone) 9%, transparent), 0 0 12px color-mix(in srgb, var(--tone) 16%, transparent);
}
.hop-progress {
  position: absolute; left: 7px; right: 7px; bottom: 0; height: 2px;
  background: var(--tone); transform-origin: left; animation: node-step 1.15s linear both;
}
.current .wire::after {
  content: ""; position: absolute; top: -2px; width: 6px; height: 6px; border-radius: 50%;
  background: #c3fff8; box-shadow: 0 0 7px #76fce9;
  animation: route-packet 1.15s ease-in-out both;
}
.paused .hop-progress, .paused .current .wire::after { animation-play-state: paused; }
@keyframes node-step { from { transform: scaleX(0); } to { transform: scaleX(1); } }
@keyframes route-packet {
  0%, 20% { left: -3px; opacity: 0; }
  27% { opacity: 1; }
  95% { opacity: 1; }
  100% { left: calc(100% - 3px); opacity: 0; }
}
figcaption { margin-top: 15px; }
@media (max-width: 800px) {
  .diagram-body { grid-template-columns: 1fr; }
  .scenario-switch { display: flex; gap: 3px; padding: 8px 12px; border: 0; border-bottom: 1px solid var(--border); }
  .scenario-switch button { justify-content: center; margin: 0; width: auto; }
}
@media (max-width: 600px) {
  .scenario-heading { padding: 12px 14px; gap: 8px; }
  .diagram-symbol { width: 30px; height: 30px; }
  .scenario-heading .playback { padding-inline: 7px; }
  .scenario-switch button { flex: 1; padding: 8px 3px; gap: 4px; font-size: 12px; }
  .flow-lane ol { flex-direction: column; }
  .flow-lane li:not(:last-child) { margin: 0 0 15px; }
  .flow-node { grid-template-columns: 30px minmax(0, 1fr); gap: 0 10px; padding: 8px 12px; }
  .node-symbol { grid-row: span 2; margin: 0; align-self: center; }
  .flow-node small { margin: 0; }
  .wire { width: 15px; top: 100%; left: 27px; transform: rotate(90deg); transform-origin: left center; }
}
</style>
