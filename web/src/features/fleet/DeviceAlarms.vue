<script setup lang="ts">
import { computed, ref, watch } from "vue";
import type { Request } from "../../request";
import type { Grant } from "../../workspace";
import type { Alarm, Model, ModelSummary, Rule } from "./types";
import { useAlarmList } from "./alarmList";
import { modelKey } from "./modelCatalog";

const props = defineProps<{
  request: Request;
  grant: Grant;
  busy: boolean;
  run: (work: () => Promise<void>) => Promise<void>;
  models: ModelSummary[];
  definition: (id: string, version: number) => Promise<Model>;
  moreModels: boolean;
  loadModels: () => Promise<void>;
}>();
const emit = defineEmits<{ message: [string]; history: [Alarm]; moreModels: [] }>();
const { request } = props;
const { alarms, nextAlarm, openedAlarm, loadAlarms, refreshOpenedAlarm, refreshLoadedAlarms } = useAlarmList(request);
type RulePage = { items: Rule[]; next: string };
const rules = ref<Rule[]>([]);
const nextRule = ref("");
async function loadRules(more = false) {
  const page = await request<RulePage>("/rules" + (more ? "?after=" + nextRule.value : ""));
  rules.value = more ? [...rules.value, ...page.items] : page.items;
  nextRule.value = page.next;
}
const analyzing = ref(false);
function webhookEventLabel(event: string) {
  return ({ opened: "触发", recovered: "恢复", retired: "退役关闭", rule_replaced: "规则替换关闭" } as Record<string, string>)[event] ?? event;
}

type FailedDelivery = { id: string; alarmId: string; event: string; createdAt: string };
const failedDeliveries = ref<FailedDelivery[]>([]);
const nextFailure = ref("");

const note = ref(""), question = ref(""), answer = ref("");
let analysisRevision = 0;
const rule = ref<Rule>({ productId: "", modelVersion: 0, metric: "offline", threshold: 0, direction: "above", durationSeconds: 60 });
const ruleModelKey = ref("");
const ruleModel = ref<Model>();

async function loadFailures(more = false) {
  const path = "/webhook-failures" + (more ? "?before=" + nextFailure.value : "");
  const page = await request<{ items: FailedDelivery[]; next: string }>(path);
  failedDeliveries.value = more ? [...failedDeliveries.value, ...page.items] : page.items;
  nextFailure.value = page.next;
}
async function retryDelivery(item: FailedDelivery) {
  if (!globalThis.confirm(`补发告警 #${item.alarmId} 的${webhookEventLabel(item.event)}通知？`)) return;
  await request(`/webhook-failures/${item.id}/retries`, "POST");
  emit("message", "已加入补发队列，等待接收端确认");
  await loadFailures();
}

async function chooseRuleModel(key: string) {
  const selected = props.models.find(m => modelKey(m) === key);
  ruleModel.value = selected ? await props.definition(selected.id, selected.version) : undefined;
  ruleModelKey.value = key;
}

const listedRule = computed(() => rules.value.find(r => r.productId === rule.value.productId && r.modelVersion === rule.value.modelVersion && r.metric === rule.value.metric));
// The selected metric may already have a rule beyond the visible list page.
const lookup = computed(() => {
  const { productId, modelVersion, metric } = rule.value;
  if (!props.grant.write || !nextRule.value || listedRule.value || !productId || !metric) return "";
  return new URLSearchParams({ productId, modelVersion: String(modelVersion), metric }).toString();
});
const resolved = ref<{ query: string; rule?: Rule }>();
const lookupError = ref("");
watch([lookup, rules], async ([query], _, onCleanup) => {
  let current = true;
  onCleanup(() => { current = false; });
  resolved.value = undefined;
  lookupError.value = "";
  if (!query) return;
  try {
    const page = await request<RulePage>("/rules?" + query);
    if (current) resolved.value = { query, rule: page.items[0] };
  } catch (error) {
    if (current) lookupError.value = (error as Error).message;
  }
});
const resolvingRule = computed(() => !!lookup.value && resolved.value?.query !== lookup.value);
const existingRule = computed(() => listedRule.value ?? (lookup.value && resolved.value?.query === lookup.value ? resolved.value.rule : undefined));
watch(() => existingRule.value?.id, () => {
  const current = existingRule.value;
  rule.value.direction = current?.direction ?? "above";
  rule.value.durationSeconds = current?.durationSeconds ?? 60;
  rule.value.threshold = current?.threshold ?? ruleModel.value?.metrics.find(m => m.key === rule.value.metric)?.min ?? 0;
});
async function createRule() {
  if (resolvingRule.value) return;
  const previous = existingRule.value;
  if (previous && !globalThis.confirm("替换当前规则并关闭它的活动告警？历史记录将保留原阈值。")) return;
  await request("/rules","POST",{...rule.value, replacesId:previous?.id});
  await refreshLoadedAlarms();
  await loadRules();
  emit("message", "告警规则已启用");
}
watch(ruleModel, (model) => {
  rule.value.productId = model?.id ?? "";
  rule.value.modelVersion = model?.version ?? 0;
  const field=model?.metrics[0];
  rule.value.metric=field?.key ?? "offline";
  rule.value.threshold=field?.min ?? 0;
});
function selectAlarm(alarm: Alarm) {
  analysisRevision++;
  analyzing.value=false;
  openedAlarm.value=alarm;
  note.value=question.value=answer.value="";
}
async function confirmAlarm() {
  if(!openedAlarm.value)return;
  const id=openedAlarm.value.id;
  await request("/alarms/"+id+"/confirmation","POST",{note:note.value});
  await refreshOpenedAlarm();
}
async function analyze() {
  if(!openedAlarm.value || analyzing.value)return;
  const revision=++analysisRevision;
  const id=openedAlarm.value.id;
  analyzing.value=true;
  answer.value="";
  try {
    const result=await request<{answer:string}>("/alarms/"+id+"/analysis","POST",{question:question.value});
    if(revision===analysisRevision)answer.value=result.answer;
  } catch(error) {
    if(revision===analysisRevision)answer.value=(error as Error).message;
  } finally {
    if(revision===analysisRevision)analyzing.value=false;
  }
}
const date = (value?: string) => value ? new Date(value).toLocaleString("zh-CN", {hour12:false}) : "—";
const modelLabel = (id: string) => props.models.find(model => model.id === id)?.label ?? id;
const metricLabel = (r: Rule) => r.metric === "offline" ? "设备离线" : props.models.find(m => m.id === r.productId && m.version === r.modelVersion)?.metricLabels[r.metric] ?? r.metric;
async function load(refresh = false) {
  const preserveSelection = refresh && openedAlarm.value;
  await Promise.all([
    loadRules(),
    preserveSelection ? refreshLoadedAlarms() : loadAlarms(),
    loadFailures(),
  ]);
  if (!preserveSelection) {
    await props.loadModels();
    const current = props.models.find(m => modelKey(m) === ruleModelKey.value) ?? props.models[0];
    await chooseRuleModel(current ? modelKey(current) : "");
  }
}
defineExpose({ load });
</script>

<template>
  <div>
    <section>
      <h2>业务规则</h2>
      <form v-if="grant.write" class="filterbar lookup" @submit.prevent="run(createRule)">
        <label>产品与版本<select :value="ruleModelKey" :disabled="busy" @change="run(() => chooseRuleModel(($event.target as HTMLSelectElement).value))"><option v-for="m in models" :key="modelKey(m)" :value="modelKey(m)">{{ m.label }} · v{{ m.version }}</option></select></label>
        <button v-if="moreModels" type="button" :disabled="busy" @click="emit('moreModels')">加载更多模型</button>
        <label>条件<select v-model="rule.metric"><option v-for="m in ruleModel?.metrics" :key="m.key" :value="m.key">{{ m.label }}</option><option value="offline">设备离线</option></select></label>
        <label v-if="rule.metric!=='offline'">方向<select v-model="rule.direction" :disabled="resolvingRule"><option value="above">高于</option><option value="below">低于</option></select></label>
        <label v-if="rule.metric!=='offline'">阈值<input v-model.number="rule.threshold" :disabled="resolvingRule" type="number" required step="any"></label>
        <label>持续秒数<input v-model.number="rule.durationSeconds" :disabled="resolvingRule" type="number" min="1" max="86400" required></label>
        <button :disabled="busy || !ruleModel || resolvingRule">{{ existingRule ? '替换规则' : '添加规则' }}</button>
      </form>
      <p v-if="lookupError" role="alert">{{ lookupError }}</p>
      <table v-if="rules.length"><thead><tr><th>产品</th><th>条件</th><th>持续</th></tr></thead><tbody>
        <tr v-for="r in rules" :key="r.id"><td>{{ modelLabel(r.productId) }} · v{{ r.modelVersion }}</td><td>{{ metricLabel(r) }}<span v-if="r.metric!=='offline'"> {{ r.direction==='above'?'高于':'低于' }} {{ r.threshold }}</span></td><td>{{ r.durationSeconds }} 秒</td></tr>
      </tbody></table>
      <p v-else class="muted">尚未配置规则</p>
      <button v-if="nextRule" :disabled="busy" @click="run(()=>loadRules(true))">加载更多规则</button>
    </section>
    <section class="grid">
      <h2 class="padded">设备告警记录</h2>
      <table v-if="alarms.length">
        <thead><tr><th>告警</th><th>设备</th><th>触发时间</th><th>处理状态</th></tr></thead>
        <tbody><tr v-for="alarm in alarms" :key="alarm.id">
          <td><button class="record-button" :disabled="busy" @click="selectAlarm(alarm)">{{ metricLabel(alarm.rule) }} · #{{ alarm.id }}</button></td>
          <td>{{ alarm.deviceId }}</td><td>{{ date(alarm.openedAt) }}</td>
          <td>{{ alarm.retiredAt?'已关闭':alarm.recoveredAt?'已恢复':'持续中' }} · {{ alarm.confirmedAt?'已确认':'待确认' }}</td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无设备告警</p>
      <button v-if="nextAlarm" :disabled="busy" @click="run(()=>loadAlarms(true))">加载更多</button>
    </section>
    <section class="grid">
      <h2 class="padded">通知投递失败</h2>
      <table v-if="failedDeliveries.length">
        <thead><tr><th>事件 ID</th><th>设备告警</th><th>事件时间</th><th v-if="grant.write">操作</th></tr></thead>
        <tbody><tr v-for="item in failedDeliveries" :key="item.id">
          <td>{{ item.id }}</td><td>#{{ item.alarmId }} · {{ webhookEventLabel(item.event) }}</td>
          <td>{{ date(item.createdAt) }}</td>
          <td v-if="grant.write"><button :disabled="busy" @click="run(() => retryDelivery(item))">补发通知</button></td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无重试耗尽的通知</p>
      <button v-if="nextFailure" :disabled="busy" @click="run(() => loadFailures(true))">加载更多通知</button>
    </section>
    <section v-if="openedAlarm">
      <h2>{{ openedAlarm.deviceId }} · {{ metricLabel(openedAlarm.rule) }}</h2>
      <dl><dt>触发</dt><dd>{{ date(openedAlarm.openedAt) }}</dd><dt>实测</dt><dd>{{ openedAlarm.value ?? '—' }}</dd><dt>{{ openedAlarm.retiredAt ? '关闭' : '恢复' }}</dt><dd>{{ date(openedAlarm.retiredAt || openedAlarm.recoveredAt) }}</dd><dt>确认</dt><dd>{{ openedAlarm.confirmedBy || '—' }} {{ date(openedAlarm.confirmedAt) }}</dd></dl>
      <p v-if="openedAlarm.note">{{ openedAlarm.note }}</p>
      <button :disabled="busy" @click="emit('history', openedAlarm!)">查看告警时段曲线</button>
      <form v-if="grant.write && !openedAlarm.confirmedAt" class="filterbar lookup" @submit.prevent="run(confirmAlarm)">
        <label>处理记录<input v-model="note" maxlength="300"></label><button :disabled="busy">确认告警</button>
      </form>
      <form v-if="grant.diagnose" class="filterbar lookup" @submit.prevent="analyze">
        <label>向 AI 告警助手追问<input v-model="question" maxlength="300" placeholder="例如，接下来应核对什么？"></label>
        <button :disabled="analyzing">{{ analyzing?'分析中…':'分析此告警' }}</button>
      </form>
      <pre v-if="answer" class="fleet-answer" role="status">{{ answer }}</pre>
    </section>
  </div>
</template>

<style scoped>
.fleet-answer { white-space: pre-wrap; overflow-wrap: anywhere; }
</style>
