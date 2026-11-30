<script setup lang="ts">
import { ArrowRight, Expand, Network, X } from "@lucide/vue";
import { computed, ref, useId } from "vue";

type Lane = { title: string; steps: [name: string, detail: string][] };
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
const active = ref<Scenario>("上行遥测");
const lanes = computed(() => diagrams[active.value]);
const dialog = ref<HTMLDialogElement>();
const titleId = useId();
</script>

<template>
  <div class="scenario-entry">
    <button type="button" class="row-action" aria-haspopup="dialog" @click="dialog?.showModal()">
      <Network aria-hidden="true" />查看场景链路图<Expand aria-hidden="true" />
    </button>
  </div>
  <dialog ref="dialog" class="scenario-dialog" :aria-labelledby="titleId">
    <div class="scenario-heading">
      <h2 :id="titleId">场景链路图</h2>
      <button type="button" class="icon-button" aria-label="关闭链路图" @click="dialog?.close()"><X /></button>
    </div>
    <div class="segments scenario-switch" role="group" aria-label="选择链路场景">
      <button v-for="(_, name) in diagrams" :key="name" type="button"
        :aria-pressed="active === name" @click="active = name">{{ name }}</button>
    </div>
    <figure :aria-label="active + '架构示意'">
      <div v-for="lane in lanes" :key="lane.title" class="flow-lane">
        <h3>{{ lane.title }}</h3>
        <ol>
          <li v-for="([name, detail], index) in lane.steps" :key="name">
            <div class="flow-node"><strong>{{ name }}</strong><span>{{ detail }}</span></div>
            <ArrowRight v-if="index < lane.steps.length - 1" aria-hidden="true" />
          </li>
        </ol>
      </div>
      <figcaption>架构示意 · 实时抓取状态见平台监控</figcaption>
    </figure>
  </dialog>
</template>

<style scoped>
.scenario-entry { margin-top: 14px; }
.scenario-dialog {
  box-sizing: border-box;
  width: min(880px, calc(100% - 24px));
  max-height: 88dvh;
  padding: clamp(16px, 3vw, 28px);
  border: 1px solid var(--border);
  border-radius: 14px;
  color: #24344d;
  background: white;
  box-shadow: 0 16px 48px #182e4829;
}
.scenario-dialog::backdrop { background: #14233e66; }
.scenario-heading { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.scenario-switch { width: fit-content; margin: 14px 0; }
.scenario-switch button { min-height: 34px; padding-inline: 12px; }
.scenario-dialog figure { margin: 0; }
.flow-lane { padding: 12px 0; border-top: 1px solid #e4e9f1; }
.flow-lane h3 { font-size: 14px; margin: 0 0 9px; }
.flow-lane ol { list-style: none; margin: 0; padding: 0; display: flex; align-items: stretch; }
.flow-lane li { display: flex; align-items: center; position: relative; flex: 1; min-width: 0; }
.flow-lane li:not(:last-child) { margin-right: 22px; }
.flow-lane li > svg { position: absolute; right: -18px; width: 14px; color: #7384a0; }
.flow-node { width: 100%; height: 100%; box-sizing: border-box; padding: 9px 10px; border: 1px solid #dce5f1; border-radius: 8px; background: #f6f8fc; overflow-wrap: anywhere; }
.flow-node strong, .flow-node span { display: block; }
.flow-node strong { font-size: 13px; }
.flow-node span, figcaption { font-size: 12px; color: #54667e; }
figcaption { margin-top: 6px; }
@media (max-width: 600px) {
  .flow-lane ol { flex-direction: column; }
  .flow-lane li:not(:last-child) { margin: 0 0 14px; }
  .flow-lane li > svg { left: 16px; right: auto; bottom: -14px; height: 14px; transform: rotate(90deg); }
  .flow-node { display: flex; flex-wrap: wrap; align-items: baseline; gap: 2px 10px; }
}
</style>
