<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { Activity, BellRing, Cpu, Download, Layers3 } from "@lucide/vue";
import EnergyHistory, { type EnergyPoint } from "./EnergyHistory.vue";
import type { Grant } from "./workspace";
import type { Request } from "./access";

type Metric = { key: string; label: string; unit: string; min: number; max: number };
type Model = { id: string; label: string; version: number; metrics: Metric[] };
type Device = { deviceId: string; productId: string; siteId: string; lifecycle: string; revoked: boolean; lastSeenAt?: string };
type Site = { siteId: string; productId: string; devices: number; freshSamples: number; activePowerKw: number|null; availableEnergyKwh: number|null; availableUpKw: number|null; availableDownKw: number|null };
type Shadow = { version: number; desired: { reportIntervalSeconds?: number }; reportedVersion: number; reported: { reportIntervalSeconds?: number }; inSync: boolean };
type Rule = { id?: number; productId: string; metric: string; threshold: number; direction: string; durationSeconds: number };
type Alarm = { id: number; deviceId: string; rule: Rule; openedAt: string; value?: number; confirmedAt?: string; confirmedBy?: string; note?: string; recoveredAt?: string };
const props = defineProps<{ tenant: string; grant: Grant; api: Request; refreshKey: number }>();
const root = computed(() => "/tenants/" + encodeURIComponent(props.tenant) + "/energy");
const tab = ref<"sites"|"devices"|"alarms">("sites");
const models = ref<Model[]>([]), sites = ref<Site[]>([]), devices = ref<Device[]>([]), alarms = ref<Alarm[]>([]), rules = ref<Rule[]>([]);
const message = ref(""), failure = ref(""), busy = ref(false), analyzing = ref(false);
const site = ref(""), product = ref(""), nextDevice = ref(""), nextAlarm = ref(0);
const selected = ref<Device>(), shadow = ref<Shadow>(), desiredSeconds = ref(60), siteEdit = ref(""), nextSecret = ref("");
const csv = ref<File>(), csvInput = ref<HTMLInputElement>();
const metric = ref(""), interval = ref(24), window = ref({ from: "", to: "" });
const history = ref<{ points: EnergyPoint[]; metric: Metric }>();
const openedAlarm = ref<Alarm>(), note = ref(""), question = ref(""), answer = ref("");
let analysisRevision = 0;
const rule = ref<Rule>({ productId:"energy-storage", metric:"batteryTemperatureC", threshold:55, direction:"above", durationSeconds:60 });
const ruleModel = computed(() => models.value.find(model => model.id === rule.value.productId));
const deviceModel = computed(() => models.value.find(model => model.id === selected.value?.productId));
const alarmFocus = ref<number>();
const confirm = (text: string) => globalThis.confirm(text);
const labels: Record<string,string> = { active:"启用", disabled:"停用", retired:"退役" };
const date = (value?: string) => value ? new Date(value).toLocaleString("zh-CN", {hour12:false}) : "—";
const modelLabel = (id: string) => models.value.find(model => model.id === id)?.label ?? id;
const metricLabel = (r: Rule) => r.metric === "offline" ? "设备离线" : models.value.find(model => model.id === r.productId)?.metrics.find(m => m.key === r.metric)?.label ?? r.metric;
const devicePath = (id: string, path = "") => "/devices/" + encodeURIComponent(id) + path;

async function run(work: () => Promise<void>) {
  if (busy.value) return;
  busy.value = true;
  failure.value = "";
  message.value = "";
  try { await work(); }
  catch (error) { failure.value = (error as Error).message; }
  finally { busy.value = false; }
}
function request<T>(path: string, method = "GET", body?: unknown) {
  return props.api<T>(root.value + path, method, body);
}
async function loadDevices(more = false) {
  const params=new URLSearchParams({site:site.value.trim(),product:product.value,after:more?nextDevice.value:""});
  const page=await request<{items:Device[];next:string}>("/devices?"+params);
  devices.value=more?[...devices.value,...page.items]:page.items;
  nextDevice.value=page.next;
}
async function loadAlarms(more = false) {
  const page=await request<{items:Alarm[];next:number}>("/alarms"+(more?"?before="+nextAlarm.value:""));
  alarms.value=more?[...alarms.value,...page.items]:page.items;
  nextAlarm.value=page.next;
}
async function openTab(next: typeof tab.value) {
  tab.value=next;
  if(next==="sites") sites.value=await request<Site[]>("/sites");
  if(next==="devices") await loadDevices();
  if(next==="alarms") [rules.value]=await Promise.all([request<Rule[]>("/rules"),loadAlarms()]);
}
onMounted(() => run(async () => {
  models.value=await request<Model[]>("/models");
  await openTab("sites");
}));

watch(()=>props.refreshKey,()=>run(async()=>{
  await openTab(tab.value);
  if(tab.value==="devices" && selected.value){
    shadow.value=await request<Shadow>(devicePath(selected.value.deviceId,"/shadow"));
    await readHistory();
  }
  if(tab.value==="alarms" && openedAlarm.value) {
    openedAlarm.value=alarms.value.find(a=>a.id===openedAlarm.value?.id);
  }
}));

async function importDevices() {
  if(!csv.value)return;
  const res=await fetch("/console/api"+root.value+"/devices/import", {
    method:"POST",headers:{"Content-Type":"text/csv","X-Console-Request":"1"},body:csv.value,
  });
  if(!res.ok)throw Error((await res.text()).trim() || "导入失败");
  csv.value=undefined;
  if(csvInput.value)csvInput.value.value="";
  message.value="设备已导入";
  await loadDevices();
}
async function selectDevice(device: Device) {
  selected.value=device;
  siteEdit.value=device.siteId;
  nextSecret.value="";
  shadow.value=undefined;
  history.value=undefined;
  metric.value=deviceModel.value?.metrics[0]?.key ?? "";
  alarmFocus.value=undefined;
  shadow.value=await request<Shadow>(devicePath(device.deviceId,"/shadow"));
  desiredSeconds.value=shadow.value.desired.reportIntervalSeconds ?? 60;
  await readHistory();
}
async function updateDevice(change: Record<string,unknown>) {
  if(!selected.value)return;
  const id=selected.value.deviceId;
  await request(devicePath(id),"PATCH",change);
  await loadDevices();
  selected.value=devices.value.find(d=>d.deviceId===id);
  nextSecret.value="";
  message.value="设备已更新";
}
async function saveShadow() {
  if(!selected.value || !shadow.value)return;
  const path=devicePath(selected.value.deviceId,"/shadow");
  await request(path,"PUT",{version:shadow.value.version,settings:{reportIntervalSeconds:desiredSeconds.value}});
  shadow.value=await request<Shadow>(path);
  message.value=shadow.value.inSync?"设备已同步":"期望配置已保存，等待设备回报";
}
function historyPath(field: string) {
  const params = new URLSearchParams({
    metric: field, from: window.value.from, to: window.value.to,
    clock: alarmFocus.value === undefined ? "" : "received",
  });
  return devicePath(selected.value!.deviceId, "/history") + "?" + params;
}
async function readHistory() {
  history.value=undefined;
  if(!selected.value || !metric.value)return;
  const end=alarmFocus.value===undefined?Date.now():alarmFocus.value+15*60_000;
  const start=alarmFocus.value===undefined?end-interval.value*3600_000:alarmFocus.value-15*60_000;
  window.value={from:new Date(start).toISOString(),to:new Date(end).toISOString()};
  history.value=await request<{metric:Metric;points:EnergyPoint[]}>(historyPath(metric.value));
}
async function openAlarmHistory(alarm: Alarm) {
  site.value=product.value="";
  await openTab("devices");
  const device=devices.value.find(d=>d.deviceId===alarm.deviceId) ?? {
    deviceId:alarm.deviceId,productId:alarm.rule.productId,siteId:"",lifecycle:"",revoked:false,
  };
  await selectDevice(device);
  if(alarm.rule.metric!=="offline")metric.value=alarm.rule.metric;
  alarmFocus.value=Date.parse(alarm.openedAt);
  await readHistory();
}
async function createRule() {
  await request("/rules","POST",rule.value);
  rules.value=await request<Rule[]>("/rules");
  message.value="告警规则已启用";
}
watch(()=>rule.value.productId,()=> {
  const field=ruleModel.value?.metrics[0];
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
  await loadAlarms();
  openedAlarm.value=alarms.value.find(a=>a.id===id);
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
</script>

<template>
  <div class="tabs energy-tabs">
    <button :aria-pressed="tab==='sites'" :disabled="busy" @click="run(()=>openTab('sites'))"><Layers3/>站点总览</button>
    <button :aria-pressed="tab==='devices'" :disabled="busy" @click="run(()=>openTab('devices'))"><Cpu/>设备与影子</button>
    <button :aria-pressed="tab==='alarms'" :disabled="busy" @click="run(()=>openTab('alarms'))"><BellRing/>设备告警</button>
  </div>
  <p v-if="failure" role="alert" class="error">{{ failure }}</p>
  <p v-if="message" role="status">{{ message }}</p>

  <template v-if="tab==='sites'">
    <section class="grid">
      <div class="padded"><h2>站点指标</h2><p class="muted">按站点和产品汇总近 15 分钟内各设备的最新样本。</p></div>
      <table v-if="sites.length">
        <thead><tr><th>站点</th><th>产品</th><th>有样本 / 设备</th><th>有功 kW</th><th>可用 kWh</th><th>可上调 kW</th><th>可下调 kW</th></tr></thead>
        <tbody><tr v-for="item in sites" :key="item.siteId+item.productId">
          <td>{{ item.siteId }}</td><td>{{ modelLabel(item.productId) }}</td><td>{{ item.freshSamples }} / {{ item.devices }}</td>
          <td>{{ item.activePowerKw ?? '—' }}</td><td>{{ item.availableEnergyKwh ?? '—' }}</td>
          <td>{{ item.availableUpKw ?? '—' }}</td><td>{{ item.availableDownKw ?? '—' }}</td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无站点设备</p>
    </section>
    <section v-for="model in models" :key="model.id">
      <h2>{{ model.label }} · v{{ model.version }}</h2>
      <table>
        <thead><tr><th>测点</th><th>字段</th><th>单位</th><th>范围</th></tr></thead>
        <tbody><tr v-for="field in model.metrics" :key="field.key"><td>{{ field.label }}</td><td><code>{{ field.key }}</code></td><td>{{ field.unit }}</td><td>{{ field.min }} ～ {{ field.max }}</td></tr></tbody>
      </table>
    </section>
  </template>

  <template v-if="tab==='devices'">
    <form class="filterbar lookup" @submit.prevent="run(()=>loadDevices())">
      <label>站点<input v-model="site" placeholder="完整站点 ID"></label>
      <label>产品<select v-model="product"><option value="">全部</option><option v-for="m in models" :key="m.id" :value="m.id">{{ m.label }}</option></select></label>
      <button :disabled="busy">筛选</button>
    </form>
    <form v-if="grant.registerDevices" class="filterbar lookup" @submit.prevent="run(importDevices)">
      <label>批量导入 CSV<input ref="csvInput" type="file" accept=".csv,text/csv" @change="csv=($event.target as HTMLInputElement).files?.[0]"></label>
      <button :disabled="busy || !csv">导入</button>
      <small class="muted">表头 deviceId,productId,siteId,secret · 每次最多 20 台</small>
    </form>
    <section class="grid">
      <table v-if="devices.length">
        <thead><tr><th>设备</th><th>产品</th><th>站点</th><th>状态</th><th>最近上报</th></tr></thead>
        <tbody><tr v-for="d in devices" :key="d.deviceId">
          <td><button class="record-button" :disabled="busy" @click="run(()=>selectDevice(d))">{{ d.deviceId }}</button></td>
          <td>{{ modelLabel(d.productId) }}</td><td>{{ d.siteId || '—' }}</td><td>{{ labels[d.lifecycle] }}{{ d.revoked ? ' · 凭据已吊销' : '' }}</td><td>{{ date(d.lastSeenAt) }}</td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无匹配的设备</p>
      <button v-if="nextDevice" :disabled="busy" @click="run(()=>loadDevices(true))">加载更多</button>
    </section>

    <section v-if="selected">
      <h2>{{ selected.deviceId }}</h2>
      <template v-if="grant.registerDevices && selected.lifecycle && selected.lifecycle!=='retired'">
        <form class="filterbar lookup" @submit.prevent="run(()=>updateDevice({siteId:siteEdit.trim()}))">
          <label>所属站点<input v-model="siteEdit" maxlength="64"></label><button :disabled="busy">保存站点</button>
          <button type="button" :disabled="busy" @click="run(()=>updateDevice({lifecycle:selected?.lifecycle==='active'?'disabled':'active'}))">{{ selected.lifecycle==='active'?'停用':'启用' }}</button>
          <button type="button" :disabled="busy" @click="confirm('确认退役此设备？退役后无法恢复。') && run(()=>updateDevice({lifecycle:'retired'}))">退役</button>
        </form>
        <form class="filterbar lookup" @submit.prevent="run(()=>updateDevice({secret:nextSecret}))">
          <label>新设备密钥<input v-model="nextSecret" type="password" minlength="16" maxlength="72" autocomplete="new-password"></label>
          <button :disabled="busy || !nextSecret">轮换密钥</button>
          <button type="button" :disabled="busy || selected.revoked" @click="confirm('确认吊销此设备的凭据？') && run(()=>updateDevice({revoke:true}))">吊销凭据</button>
        </form>
      </template>
      <h3>设备影子</h3>
      <dl v-if="shadow">
        <dt>期望配置</dt><dd>v{{ shadow.version }} · {{ shadow.desired.reportIntervalSeconds ?? '未配置' }}{{ shadow.desired.reportIntervalSeconds ? ' 秒' : '' }}</dd>
        <dt>设备回报</dt><dd>v{{ shadow.reportedVersion }} · {{ shadow.reported.reportIntervalSeconds ?? '暂无' }}{{ shadow.reported.reportIntervalSeconds ? ' 秒' : '' }}</dd>
        <dt>同步状态</dt><dd>{{ shadow.inSync?'已同步':shadow.version?'待同步':'未配置' }}</dd>
      </dl>
      <form v-if="shadow && grant.write && (!selected.lifecycle || selected.lifecycle==='active') && !selected.revoked" class="filterbar lookup" @submit.prevent="run(saveShadow)">
        <label>上报周期（秒）<input v-model.number="desiredSeconds" type="number" min="1" max="3600" required></label>
        <button :disabled="busy">保存期望配置</button>
      </form>

      <template v-if="deviceModel">
        <h3><Activity aria-hidden="true"/> 测点历史</h3>
        <form class="filterbar lookup" @submit.prevent="alarmFocus=undefined; run(readHistory)">
          <label>测点<select v-model="metric"><option v-for="m in deviceModel.metrics" :key="m.key" :value="m.key">{{ m.label }}</option></select></label>
          <label>范围<select v-model.number="interval"><option :value="1">最近 1 小时</option><option :value="24">最近 24 小时</option><option :value="168">最近 7 天</option></select></label>
          <button :disabled="busy">查询</button>
          <a v-if="history" class="button-link" :href="'/console/api'+root+historyPath(history.metric.key)+'&format=csv'"><Download/>导出 CSV</a>
        </form>
        <p v-if="history" class="muted">{{ history.metric.label }} · {{ history.metric.unit }}<span v-if="alarmFocus!==undefined"> · 告警前后 15 分钟</span></p>
        <EnergyHistory v-if="history" :points="history.points" :from="window.from" :to="window.to" :unit="history.metric.unit"/>
      </template>
    </section>
  </template>

  <template v-if="tab==='alarms'">
    <section>
      <h2>业务规则</h2>
      <form v-if="grant.write" class="filterbar lookup" @submit.prevent="run(createRule)">
        <label>产品<select v-model="rule.productId"><option v-for="m in models" :key="m.id" :value="m.id">{{ m.label }}</option></select></label>
        <label>条件<select v-model="rule.metric"><option v-for="m in ruleModel?.metrics" :key="m.key" :value="m.key">{{ m.label }}</option><option value="offline">设备离线</option></select></label>
        <label v-if="rule.metric!=='offline'">方向<select v-model="rule.direction"><option value="above">高于</option><option value="below">低于</option></select></label>
        <label v-if="rule.metric!=='offline'">阈值<input v-model.number="rule.threshold" type="number" required step="any"></label>
        <label>持续秒数<input v-model.number="rule.durationSeconds" type="number" min="1" max="86400" required></label>
        <button :disabled="busy">添加规则</button>
      </form>
      <table v-if="rules.length"><thead><tr><th>产品</th><th>条件</th><th>持续</th></tr></thead><tbody>
        <tr v-for="r in rules" :key="r.id"><td>{{ modelLabel(r.productId) }}</td><td>{{ metricLabel(r) }}<span v-if="r.metric!=='offline'"> {{ r.direction==='above'?'高于':'低于' }} {{ r.threshold }}</span></td><td>{{ r.durationSeconds }} 秒</td></tr>
      </tbody></table>
      <p v-else class="muted">尚未配置规则</p>
    </section>
    <section class="grid">
      <h2 class="padded">设备告警记录</h2>
      <table v-if="alarms.length">
        <thead><tr><th>告警</th><th>设备</th><th>触发时间</th><th>处理状态</th></tr></thead>
        <tbody><tr v-for="alarm in alarms" :key="alarm.id">
          <td><button class="record-button" :disabled="busy" @click="selectAlarm(alarm)">{{ metricLabel(alarm.rule) }} · #{{ alarm.id }}</button></td>
          <td>{{ alarm.deviceId }}</td><td>{{ date(alarm.openedAt) }}</td>
          <td>{{ alarm.recoveredAt?'已恢复':'持续中' }} · {{ alarm.confirmedAt?'已确认':'待确认' }}</td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无设备告警</p>
      <button v-if="nextAlarm" :disabled="busy" @click="run(()=>loadAlarms(true))">加载更多</button>
    </section>
    <section v-if="openedAlarm">
      <h2>{{ openedAlarm.deviceId }} · {{ metricLabel(openedAlarm.rule) }}</h2>
      <dl><dt>触发</dt><dd>{{ date(openedAlarm.openedAt) }}</dd><dt>实测</dt><dd>{{ openedAlarm.value ?? '—' }}</dd><dt>恢复</dt><dd>{{ date(openedAlarm.recoveredAt) }}</dd><dt>确认</dt><dd>{{ openedAlarm.confirmedBy || '—' }} {{ date(openedAlarm.confirmedAt) }}</dd></dl>
      <p v-if="openedAlarm.note">{{ openedAlarm.note }}</p>
      <button :disabled="busy" @click="run(()=>openAlarmHistory(openedAlarm!))">查看告警时段曲线</button>
      <form v-if="grant.write && !openedAlarm.confirmedAt" class="filterbar lookup" @submit.prevent="run(confirmAlarm)">
        <label>处理记录<input v-model="note" maxlength="300"></label><button :disabled="busy">确认告警</button>
      </form>
      <form v-if="grant.diagnose" class="filterbar lookup" @submit.prevent="analyze">
        <label>向 AI 告警助手追问<input v-model="question" maxlength="300" placeholder="例如，接下来应核对什么？"></label>
        <button :disabled="analyzing">{{ analyzing?'分析中…':'分析此告警' }}</button>
      </form>
      <pre v-if="answer" class="energy-answer" role="status">{{ answer }}</pre>
    </section>
  </template>
</template>

<style scoped>
.energy-tabs { margin-bottom: 16px; }
.energy-tabs svg, h3 svg { vertical-align: middle; }
h3 svg { width: 17px; }
.energy-answer { white-space: pre-wrap; overflow-wrap: anywhere; }
</style>
