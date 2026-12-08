<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { Activity, BellRing, Cpu, Download, Layers3 } from "@lucide/vue";
import DeviceAccess from "../devices/DeviceAccess.vue";
import { otaStates } from "./ota";
import OTAWorkspace from "./OTAWorkspace.vue";
import VehicleAssistant from "./VehicleAssistant.vue";
import InsightPanel from "./InsightPanel.vue";
import MeasurementHistory from "./MeasurementHistory.vue";
import type { AccessProfile } from "../devices/accessProfile";
import type { Alarm, Device, FleetPoint, Metric, Model, Rule, Shadow, Site } from "./types";
import { useAlarmList } from "./alarmList";
import { modelKey, useModelCatalog } from "./modelCatalog";
import ProductModels from "./ProductModels.vue";
import EnergySites from "./EnergySites.vue";
import type { Grant } from "../../workspace";
import type { Request } from "../../request";

function webhookEventLabel(event: string) {
  return ({ opened: "触发", recovered: "恢复", retired: "退役关闭" } as Record<string, string>)[event] ?? event;
}
const props = defineProps<{ tenant: string; deviceId: string; uploadOrigin?:string; grant: Grant; api: Request; refreshKey: number }>();
const root = computed(() => "/tenants/" + encodeURIComponent(props.tenant) + "/fleet");
const tab = ref<"sites"|"models"|"devices"|"alarms"|"ota">("devices");
const {models, definitions, definition, loadModels} = useModelCatalog(request);
const inspectedModel = ref<Model>();
const energyModels = ref<Model[]>([]);
const moreSites = ref(false);
const {alarms, nextAlarm, openedAlarm, loadAlarms, refreshOpenedAlarm, refreshLoadedAlarms} = useAlarmList(request);
const sites = ref<Site[]>([]), devices = ref<Device[]>([]), rules = ref<Rule[]>([]);
type FailedDelivery = { id: string; alarmId: string; event: string; createdAt: string };
const failedDeliveries = ref<FailedDelivery[]>([]);
const nextFailure = ref("");
const message = ref(""), failure = ref(""), busy = ref(false), analyzing = ref(false);
const site = ref(""), product = ref(""), nextDevice = ref("");
const access = ref<AccessProfile>();
const selected = ref<Device>(), shadow = ref<Shadow>(), desiredSeconds = ref(60), siteEdit = ref(""), nextSecret = ref("");
const csv = ref<File>(), csvInput = ref<HTMLInputElement>();
const metric = ref(""), interval = ref(24), window = ref({ from: "", to: "" });
const history = ref<{ points: FleetPoint[]; metric: Metric }>();
const note = ref(""), question = ref(""), answer = ref("");
let analysisRevision = 0;
const rule = ref<Rule>({ productId: "", modelVersion: 0, metric: "offline", threshold: 0, direction: "above", durationSeconds: 60 });
const ruleModelKey = ref("");
const ruleModel = computed(() => definitions.value[ruleModelKey.value]);
const deviceModel = ref<Model>();
const firmware = ref<{hardware:string;version:string;lastJob:string;status:string;targetVersion:string}>();
async function readFirmware(id:string) {
 const state = await request<NonNullable<typeof firmware.value>>(devicePath(id,"/firmware"));
 if (selected.value?.deviceId===id) firmware.value=state;
}
const supportsVehicle = computed(() => deviceModel.value?.metrics.some(m => m.key === "speedKmh" && m.unit === "km/h")
  && deviceModel.value.metrics.some(m => m.key === "odometerKm" && m.unit === "km"));
const alarmFocus = ref<number>();
const confirm = (text: string) => globalThis.confirm(text);
const labels: Record<string,string> = { active:"启用", disabled:"停用", retired:"退役" };
const date = (value?: string) => value ? new Date(value).toLocaleString("zh-CN", {hour12:false}) : "—";
const modelLabel = (id: string) => models.value.find(model => model.id === id)?.label ?? id;
const metricLabel = (r: Rule) => r.metric === "offline" ? "设备离线" : models.value.find(m => m.id === r.productId && m.version === r.modelVersion)?.metricLabels[r.metric] ?? r.metric;
const accessPath = (id: string) => "/tenants/" + encodeURIComponent(props.tenant) + "/devices/" + encodeURIComponent(id) + "/access";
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
async function loadFailures(more = false) {
  const path = "/webhook-failures" + (more ? "?before=" + nextFailure.value : "");
  const page = await request<{ items: FailedDelivery[]; next: string }>(path);
  failedDeliveries.value = more ? [...failedDeliveries.value, ...page.items] : page.items;
  nextFailure.value = page.next;
}
async function retryDelivery(item: FailedDelivery) {
  if (!confirm(`补发告警 #${item.alarmId} 的${webhookEventLabel(item.event)}通知？`)) return;
  await request(`/webhook-failures/${item.id}/retries`, "POST");
  message.value = "已加入补发队列，等待接收端确认";
  await loadFailures();
}
async function openTab(next: typeof tab.value) {
  tab.value=next;
  if(next==="models") await loadModels();
  if(next==="sites") {
    await loadSites();
    energyModels.value = await Promise.all(["energy-storage","virtual-power-plant"].map(id => definition(id,1)));
  }
  if(next==="devices") await loadDevices();
  if(next==="alarms") {
    [rules.value]=await Promise.all([request<Rule[]>("/rules"),loadAlarms(),loadFailures()]);
    await loadModels();
    await chooseRuleModel(ruleModelKey.value || (models.value[0] ? modelKey(models.value[0]) : ""));
  }
}

async function chooseRuleModel(key: string) {
  const selected = models.value.find(m => modelKey(m) === key);
  if (selected) await definition(selected.id, selected.version);
  ruleModelKey.value = key;
}

async function openSiteDevices(siteId: string) {
  site.value = siteId;
  product.value = "";
  selected.value = undefined;
  await openTab("devices");
}

async function loadSites(more = false) {
  const last = more && sites.value[sites.value.length - 1];
  const query = last ? "?" + new URLSearchParams({afterSite:last.siteId, afterProduct:last.productId}) : "";
  const page = await request<{items: Site[]; hasMore: boolean}>("/sites" + query);
  sites.value = more ? [...sites.value, ...page.items] : page.items;
  moreSites.value = page.hasMore;
}
async function publishModel(model: Model) {
  await request("/models", "POST", model);
  await loadModels();
  message.value = "物模型已发布";
}
onMounted(() => {
  void loadModels().catch(error => { failure.value = (error as Error).message; });
  void run(async () => {
    await openTab("devices");
    if (props.deviceId) await selectDevice(await request<Device>(devicePath(props.deviceId)));
  });
});

watch(()=>props.refreshKey,()=>run(async()=>{
  if (tab.value === "alarms" && openedAlarm.value) {
    await refreshLoadedAlarms();
    [rules.value] = await Promise.all([request<Rule[]>("/rules"), loadFailures()]);
    return;
  }
  await openTab(tab.value);
  if(tab.value==="devices" && selected.value){
    await loadDeviceConfig(selected.value.deviceId);
    await readHistory();
  }
}));

async function importDevices() {
  if(!csv.value)return;
  const file = csv.value;
  await request("/devices/import", "POST", file.slice(0, file.size, "text/csv"));
  csv.value=undefined;
  if(csvInput.value)csvInput.value.value="";
  message.value="设备已导入";
  await loadDevices();
}
async function selectDevice(device: Device, alarm?: Alarm) {
  firmware.value = undefined;
  deviceModel.value = undefined;
  selected.value=device;
  siteEdit.value=device.siteId;
  nextSecret.value="";
  access.value=undefined;
  shadow.value=undefined;
  history.value=undefined;
  if (device.modelVersion > 0) deviceModel.value = await definition(device.productId, device.modelVersion);
  metric.value = alarm && alarm.rule.metric !== "offline"
    ? alarm.rule.metric
    : deviceModel.value?.metrics[0]?.key ?? "";
  alarmFocus.value = alarm ? Date.parse(alarm.openedAt) : undefined;
  await loadDeviceConfig(device.deviceId);
  await readHistory();
}
async function loadDeviceConfig(id: string) {
  access.value = await props.api<AccessProfile>(accessPath(id));
  shadow.value = access.value.protocol === "mqtt" ? await request<Shadow>(devicePath(id, "/shadow")) : undefined;
  desiredSeconds.value = shadow.value?.desired.reportIntervalSeconds ?? 60;
}
async function saveAccess(profile: AccessProfile) {
  if (!selected.value) return;
  const id = selected.value.deviceId;
  await props.api(accessPath(id), "PUT", profile);
  await loadDeviceConfig(id);
  message.value = "接入配置已保存";
}
async function updateDevice(change: Record<string,unknown>) {
  if(!selected.value)return;
  const id=selected.value.deviceId;
  await request(devicePath(id),"PATCH",change);
  await loadDevices();
  selected.value=await request<Device>(devicePath(id));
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
  history.value=await request<{metric:Metric;points:FleetPoint[]}>(historyPath(metric.value));
}
async function openAlarmHistory(alarm: Alarm) {
  site.value=product.value="";
  await openTab("devices");
  const device = await request<Device>(devicePath(alarm.deviceId));
  await selectDevice(device, alarm);
}
async function createRule() {
  await request("/rules","POST",rule.value);
  rules.value=await request<Rule[]>("/rules");
  message.value="告警规则已启用";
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
</script>

<template>
  <div class="tabs fleet-tabs">
    <button :aria-pressed="tab==='devices'" :disabled="busy" @click="run(()=>openTab('devices'))"><Cpu/>设备与影子</button>
    <button :aria-pressed="tab==='models'" :disabled="busy" @click="run(()=>openTab('models'))"><Layers3/>产品物模型</button>
    <button :aria-pressed="tab==='alarms'" :disabled="busy" @click="run(()=>openTab('alarms'))"><BellRing/>设备告警</button>
    <button :aria-pressed="tab==='ota'" :disabled="busy" @click="run(()=>openTab('ota'))"><Download/>固件升级</button>
    <button :aria-pressed="tab==='sites'" :disabled="busy" @click="run(()=>openTab('sites'))"><Activity/>能源站点</button>
  </div>
  <p v-if="failure" role="alert" class="error">{{ failure }}</p>
  <p v-if="message" role="status">{{ message }}</p>

  <OTAWorkspace v-if="tab==='ota'" :upload-origin="uploadOrigin" :key="root" :base="root" :api="api" :editable="!!(grant.write && grant.registerDevices)" :refresh-key="refreshKey" />
  <ProductModels v-if="tab==='models'" :models="models" :detail="inspectedModel" @inspect="m => run(async () => { inspectedModel = await definition(m.id,m.version) })" :busy="busy" :editable="!!grant.registerDevices" @publish="model => run(() => publishModel(model))" />
  <EnergySites v-if="tab==='sites'" :models="energyModels" :sites="sites" :more="moreSites" :busy="busy" @more="run(() => loadSites(true))" @devices="id => run(() => openSiteDevices(id))" />

  <template v-if="tab==='devices'">
    <form class="filterbar lookup" @submit.prevent="run(()=>loadDevices())">
      <label>站点<input v-model="site" placeholder="完整站点 ID"></label>
      <label>产品<select v-model="product"><option value="">全部</option><option v-for="m in models.filter((model, index) => models.findIndex(item => item.id === model.id) === index)" :key="m.id" :value="m.id">{{ m.label }}</option></select></label>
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
          <td>{{ modelLabel(d.productId) }}<span v-if="d.modelVersion"> · v{{ d.modelVersion }}</span></td><td>{{ d.siteId || '—' }}</td><td>{{ labels[d.lifecycle] }}{{ d.revoked ? ' · 凭据已吊销' : '' }}</td><td>{{ date(d.lastSeenAt) }}</td>
        </tr></tbody>
      </table>
      <p v-else class="empty">暂无匹配的设备</p>
      <button v-if="nextDevice" :disabled="busy" @click="run(()=>loadDevices(true))">加载更多</button>
    </section>

    <section v-if="selected">
      <h2>{{ selected.deviceId }}</h2>
      <p v-if="deviceModel" class="muted">{{ deviceModel.label }} · v{{ deviceModel.version }}</p>
      <details v-if="['energy-storage','connected-vehicle'].includes(selected.productId)" :key="selected.deviceId" @toggle="($event.target as HTMLDetailsElement).open && run(()=>readFirmware(selected!.deviceId))"><summary>终端固件状态</summary>
        <p v-if="firmware">{{firmware.version ? firmware.hardware+' · 当前版本 '+firmware.version : '尚未收到终端的 OTA 登记'}}<span v-if="firmware.lastJob"> · 最近升级至 {{firmware.targetVersion}} · {{otaStates[firmware.status]}}</span></p>
      </details>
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
      <DeviceAccess v-if="access" :profile="access" :metrics="deviceModel?.metrics ?? []"
        :editable="!!(grant.registerDevices && selected.lifecycle && selected.lifecycle !== 'retired')" :busy="busy"
        @save="profile => run(() => saveAccess(profile))" />
      <h3 v-if="shadow">设备影子</h3>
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
        <VehicleAssistant v-if="supportsVehicle" :key="root+selected.deviceId" :api="api"
          :base="root+devicePath(selected.deviceId)+'/vehicle'" :metrics="deviceModel.metrics" :writable="!!grant.write" />
        <h3><Activity aria-hidden="true"/> 测点历史</h3>
        <form class="filterbar lookup" @submit.prevent="alarmFocus=undefined; run(readHistory)">
          <label>测点<select v-model="metric"><option v-for="m in deviceModel.metrics" :key="m.key" :value="m.key">{{ m.label }}</option></select></label>
          <label>范围<select v-model.number="interval"><option :value="1">最近 1 小时</option><option :value="24">最近 24 小时</option><option :value="168">最近 7 天</option></select></label>
          <button :disabled="busy">查询</button>
          <a v-if="history" class="button-link" :href="'/console/api'+root+historyPath(history.metric.key)+'&format=csv'"><Download/>导出 CSV</a>
        </form>
        <p v-if="history" class="muted">{{ history.metric.label }} · {{ history.metric.unit }}<span v-if="alarmFocus!==undefined"> · 告警前后 15 分钟</span></p>
        <MeasurementHistory v-if="history" :points="history.points" :from="window.from" :to="window.to" :unit="history.metric.unit"/>
        <InsightPanel v-for="m in deviceModel.metrics.filter(field=>field.key===metric)" :key="root+selected.deviceId+'/'+m.key"
          :base="root+devicePath(selected.deviceId)+'/insights/'+encodeURIComponent(m.key)" :api="api" :metric="m" :grant="grant"/>
      </template>
    </section>
  </template>

  <template v-if="tab==='alarms'">
    <section>
      <h2>业务规则</h2>
      <form v-if="grant.write" class="filterbar lookup" @submit.prevent="run(createRule)">
        <label>产品与版本<select :value="ruleModelKey" :disabled="busy" @change="run(() => chooseRuleModel(($event.target as HTMLSelectElement).value))"><option v-for="m in models" :key="modelKey(m)" :value="modelKey(m)">{{ m.label }} · v{{ m.version }}</option></select></label>
        <label>条件<select v-model="rule.metric"><option v-for="m in ruleModel?.metrics" :key="m.key" :value="m.key">{{ m.label }}</option><option value="offline">设备离线</option></select></label>
        <label v-if="rule.metric!=='offline'">方向<select v-model="rule.direction"><option value="above">高于</option><option value="below">低于</option></select></label>
        <label v-if="rule.metric!=='offline'">阈值<input v-model.number="rule.threshold" type="number" required step="any"></label>
        <label>持续秒数<input v-model.number="rule.durationSeconds" type="number" min="1" max="86400" required></label>
        <button :disabled="busy">添加规则</button>
      </form>
      <table v-if="rules.length"><thead><tr><th>产品</th><th>条件</th><th>持续</th></tr></thead><tbody>
        <tr v-for="r in rules" :key="r.id"><td>{{ modelLabel(r.productId) }} · v{{ r.modelVersion }}</td><td>{{ metricLabel(r) }}<span v-if="r.metric!=='offline'"> {{ r.direction==='above'?'高于':'低于' }} {{ r.threshold }}</span></td><td>{{ r.durationSeconds }} 秒</td></tr>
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
          <td>{{ alarm.retiredAt?'因退役关闭':alarm.recoveredAt?'已恢复':'持续中' }} · {{ alarm.confirmedAt?'已确认':'待确认' }}</td>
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
      <dl><dt>触发</dt><dd>{{ date(openedAlarm.openedAt) }}</dd><dt>实测</dt><dd>{{ openedAlarm.value ?? '—' }}</dd><dt>{{ openedAlarm.retiredAt ? '退役关闭' : '恢复' }}</dt><dd>{{ date(openedAlarm.retiredAt || openedAlarm.recoveredAt) }}</dd><dt>确认</dt><dd>{{ openedAlarm.confirmedBy || '—' }} {{ date(openedAlarm.confirmedAt) }}</dd></dl>
      <p v-if="openedAlarm.note">{{ openedAlarm.note }}</p>
      <button :disabled="busy" @click="run(()=>openAlarmHistory(openedAlarm!))">查看告警时段曲线</button>
      <form v-if="grant.write && !openedAlarm.confirmedAt" class="filterbar lookup" @submit.prevent="run(confirmAlarm)">
        <label>处理记录<input v-model="note" maxlength="300"></label><button :disabled="busy">确认告警</button>
      </form>
      <form v-if="grant.diagnose" class="filterbar lookup" @submit.prevent="analyze">
        <label>向 AI 告警助手追问<input v-model="question" maxlength="300" placeholder="例如，接下来应核对什么？"></label>
        <button :disabled="analyzing">{{ analyzing?'分析中…':'分析此告警' }}</button>
      </form>
      <pre v-if="answer" class="fleet-answer" role="status">{{ answer }}</pre>
    </section>
  </template>
</template>

<style scoped>
.fleet-tabs { margin-bottom: 16px; }
.fleet-tabs svg, h3 svg { vertical-align: middle; }
h3 svg { width: 17px; }
.fleet-answer { white-space: pre-wrap; overflow-wrap: anywhere; }
</style>
