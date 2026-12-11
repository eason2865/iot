<script setup lang="ts">
import { computed, nextTick, onMounted, ref, watch } from "vue";
import { Activity, BellRing, Cpu, Download, Layers3 } from "@lucide/vue";
import DeviceAccess from "../devices/DeviceAccess.vue";
import DeviceFirmware from "./DeviceFirmware.vue";
import OTAWorkspace from "./OTAWorkspace.vue";
import VehicleAssistant from "./VehicleAssistant.vue";
import InsightPanel from "./InsightPanel.vue";
import MeasurementHistory from "./MeasurementHistory.vue";
import type { AccessProfile } from "../devices/accessProfile";
import type { Alarm, Device, FleetPoint, Metric, Model, Shadow, Site } from "./types";
import DeviceAlarms from "./DeviceAlarms.vue";
import { useModelCatalog } from "./modelCatalog";
import ProductModels from "./ProductModels.vue";
import EnergySites from "./EnergySites.vue";
import type { Grant } from "../../workspace";
import type { Request } from "../../request";

const props = defineProps<{ tenant: string; deviceId: string; uploadOrigin?:string; grant: Grant; api: Request; refreshKey: number }>();
const root = computed(() => "/tenants/" + encodeURIComponent(props.tenant) + "/fleet");
const tab = ref<"sites"|"models"|"devices"|"alarms"|"ota">("devices");
const {models, hasMore, definition, ensureModels, loadMore, refreshModels, nextVersion} = useModelCatalog(request);
const inspectedModel = ref<Model>();
const energyModels = ref<Model[]>([]);
const moreSites = ref(false);
const alarmPanel = ref<InstanceType<typeof DeviceAlarms>>();
const visitedAlarms = ref(false);
const sites = ref<Site[]>([]), devices = ref<Device[]>([]);
const message = ref(""), failure = ref(""), busy = ref(false);
const site = ref(""), product = ref("");
const devicePage = ref({ site: "", product: "", next: "" });
const access = ref<AccessProfile>();
const configError = ref(""), historyError = ref("");
const selected = ref<Device>(), siteEdit = ref(""), nextSecret = ref("");
const shadow = ref<Shadow>(), shadowBase = ref<Shadow>(), desiredSeconds = ref(60);
const csv = ref<File>(), csvInput = ref<HTMLInputElement>();
const metric = ref(""), interval = ref(24), window = ref({ from: "", to: "" });
const history = ref<{ points: FleetPoint[]; metric: Metric }>();
const deviceModel = ref<Model>();
const supportsVehicle = computed(() => deviceModel.value?.metrics.some(m => m.key === "speedKmh" && m.unit === "km/h")
  && deviceModel.value.metrics.some(m => m.key === "odometerKm" && m.unit === "km"));
const alarmFocus = ref<number>();
const confirm = (text: string) => globalThis.confirm(text);
const labels: Record<string,string> = { active:"启用", disabled:"停用", retired:"退役" };
const date = (value?: string) => value ? new Date(value).toLocaleString("zh-CN", {hour12:false}) : "—";
const modelLabel = (id: string) => models.value.find(model => model.id === id)?.label ?? id;
const productOptions = computed(() => {
  const options = new Map(devices.value.map(d => [d.productId, d.productId] as const));
  for (const model of [...models.value].reverse()) options.set(model.id, model.label);
  return options;
});
const accessPath = (id: string) => "/tenants/" + encodeURIComponent(props.tenant) + "/devices/" + encodeURIComponent(id) + "/access";
const devicePath = (id: string, path = "") => "/devices/" + encodeURIComponent(id) + path;

defineExpose({ refreshDisabled: busy });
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
async function loadDevices(more = false, filter = devicePage.value) {
  const params = new URLSearchParams({ site: filter.site, product: filter.product, after: more ? filter.next : "" });
  const page=await request<{items:Device[];next:string}>("/devices?"+params);
  devices.value=more?[...devices.value,...page.items]:page.items;
  devicePage.value = { site: filter.site, product: filter.product, next: page.next };
}
async function applyDeviceFilters() {
  tab.value = "devices";
  await loadDevices(false, { site: site.value.trim(), product: product.value, next: "" });
}
async function openTab(next: typeof tab.value) {
  tab.value=next;
  if(next==="models") await ensureModels();
  if(next==="sites") {
    await loadSites();
    energyModels.value = await Promise.all(["energy-storage","virtual-power-plant"].map(id => definition(id,1)));
  }
  if(next==="devices") await loadDevices();
  if(next==="alarms") {
    visitedAlarms.value = true;
    await nextTick();
    await alarmPanel.value?.load();
  }
}

async function openSiteDevices(siteId: string) {
  site.value = siteId;
  product.value = "";
  selected.value = undefined;
  await applyDeviceFilters();
}

async function loadSites(more = false) {
  const last = more && sites.value[sites.value.length - 1];
  const query = last ? "?" + new URLSearchParams({afterSite:last.siteId, afterProduct:last.productId}) : "";
  const page = await request<{items: Site[]; hasMore: boolean}>("/sites" + query);
  sites.value = more ? [...sites.value, ...page.items] : page.items;
  moreSites.value = page.hasMore;
}
async function publishModel(model: Omit<Model, "version">) {
  const version = await nextVersion(model.id);
  await request("/models", "POST", {...model, version});
  inspectedModel.value = undefined;
  message.value = "物模型已发布 · v" + version;
  await refreshModels();
}
onMounted(() => {
  void ensureModels().catch(error => { failure.value = (error as Error).message; });
  void run(async () => {
    await openTab("devices");
    if (props.deviceId) await selectDevice(await request<Device>(devicePath(props.deviceId)));
  });
});

watch(()=>props.refreshKey,()=>run(async()=>{
  if (tab.value === "models") return refreshModels();
  if (tab.value === "alarms") {
    await alarmPanel.value?.load(true);
    return;
  }
  await openTab(tab.value);
  if(tab.value==="devices" && selected.value){
    const previous = selected.value;
    const device = await request<Device>(devicePath(previous.deviceId));
    if (selected.value?.deviceId !== previous.deviceId) return;
    if (siteEdit.value === previous.siteId) siteEdit.value = device.siteId;
    selected.value = device;
    await loadDevicePanels(device.deviceId);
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
  deviceModel.value = undefined;
  selected.value=device;
  siteEdit.value=device.siteId;
  nextSecret.value="";
  access.value=undefined;
  shadow.value=undefined;
  useLatestShadow();
  history.value=undefined;
  if (device.modelVersion > 0) deviceModel.value = await definition(device.productId, device.modelVersion);
  metric.value = alarm && alarm.rule.metric !== "offline"
    ? alarm.rule.metric
    : deviceModel.value?.metrics[0]?.key ?? "";
  alarmFocus.value = alarm ? Date.parse(alarm.openedAt) : undefined;
  await loadDevicePanels(device.deviceId);
}
function useLatestShadow() {
  shadowBase.value = shadow.value;
  desiredSeconds.value = shadow.value?.desired.reportIntervalSeconds ?? 60;
}
async function loadDevicePanels(id: string) {
  await Promise.all([loadDeviceConfig(id), readHistory()]);
}
async function loadDeviceConfig(id: string) {
  configError.value = "";
  try {
    access.value = await props.api<AccessProfile>(accessPath(id));
    shadow.value = access.value.protocol === "mqtt" ? await request<Shadow>(devicePath(id, "/shadow")) : undefined;
    const originalSeconds = shadowBase.value?.desired.reportIntervalSeconds ?? 60;
    if (!shadow.value || desiredSeconds.value === originalSeconds) useLatestShadow();
  } catch (error) {
    configError.value = (error as Error).message;
  }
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
  if(!selected.value || !shadowBase.value)return;
  const path=devicePath(selected.value.deviceId,"/shadow");
  await request(path,"PUT",{version:shadowBase.value.version,settings:{reportIntervalSeconds:desiredSeconds.value}});
  shadow.value=await request<Shadow>(path);
  useLatestShadow();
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
  historyError.value = "";
  history.value=undefined;
  if(!selected.value || !metric.value)return;
  const end=alarmFocus.value===undefined?Date.now():alarmFocus.value+15*60_000;
  const start=alarmFocus.value===undefined?end-interval.value*3600_000:alarmFocus.value-15*60_000;
  window.value={from:new Date(start).toISOString(),to:new Date(end).toISOString()};
  try {
    history.value = await request<{metric:Metric;points:FleetPoint[]}>(historyPath(metric.value));
  } catch (error) {
    historyError.value = (error as Error).message;
  }
}
async function openAlarmHistory(alarm: Alarm) {
  site.value=product.value="";
  await applyDeviceFilters();
  const device = await request<Device>(devicePath(alarm.deviceId));
  await selectDevice(device, alarm);
}
</script>

<template>
  <div class="tabs fleet-tabs">
    <button :aria-pressed="tab==='devices'" :disabled="busy" @click="run(()=>openTab('devices'))"><Cpu/>设备与影子</button>
    <button :aria-pressed="tab==='models'" :disabled="busy" @click="run(()=>openTab('models'))"><Layers3/>产品物模型</button>
    <button :aria-pressed="tab==='alarms'" :disabled="busy" @click="run(()=>openTab('alarms'))"><BellRing/>设备告警</button>
    <button :aria-pressed="tab==='ota'" :disabled="busy" @click="run(()=>openTab('ota'))"><Download/>OTA 固件升级</button>
    <button :aria-pressed="tab==='sites'" :disabled="busy" @click="run(()=>openTab('sites'))"><Activity/>能源站点</button>
  </div>
  <p v-if="failure" role="alert" class="error">{{ failure }}</p>
  <p v-if="message" role="status">{{ message }}</p>

  <OTAWorkspace v-if="tab==='ota'" :model-label="modelLabel" :upload-origin="uploadOrigin" :key="root" :base="root" :api="api" :editable="!!(grant.write && grant.registerDevices)" :refresh-key="refreshKey" />
  <ProductModels v-if="tab==='models'" :models="models" :more="hasMore" @more="run(loadMore)" :detail="inspectedModel" @inspect="m => run(async () => { inspectedModel = await definition(m.id,m.version) })" :busy="busy" :editable="!!grant.registerDevices" @publish="model => run(() => publishModel(model))" />
  <EnergySites v-if="tab==='sites'" :models="energyModels" :sites="sites" :more="moreSites" :busy="busy" @more="run(() => loadSites(true))" @devices="id => run(() => openSiteDevices(id))" />

  <template v-if="tab==='devices'">
    <form class="filterbar lookup" @submit.prevent="run(applyDeviceFilters)">
      <label>站点<input v-model="site" placeholder="完整站点 ID"></label>
      <label>产品<input v-model.trim="product" list="fleet-product-ids" placeholder="全部或完整产品 ID"></label>
      <datalist id="fleet-product-ids"><option v-for="[id, label] in productOptions" :key="id" :value="id">{{ label }}</option></datalist>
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
      <button v-if="devicePage.next" :disabled="busy" @click="run(()=>loadDevices(true))">加载更多</button>
    </section>

    <section v-if="selected">
      <h2>{{ selected.deviceId }}</h2>
      <p v-if="deviceModel" class="muted">{{ deviceModel.label }} · v{{ deviceModel.version }}</p>
      <DeviceFirmware v-if="deviceModel?.supportsOta" :key="selected.deviceId" :api="api" :tenant="tenant" :device="selected.deviceId" :refresh-key="refreshKey" />
      <template v-if="grant.registerDevices && selected.lifecycle && selected.lifecycle!=='retired'">
        <form class="filterbar lookup" @submit.prevent="run(()=>updateDevice({siteId:siteEdit.trim()}))">
          <label>所属站点<input v-model="siteEdit" maxlength="64"></label><button :disabled="busy">保存站点</button>
          <button type="button" :disabled="busy" @click="run(()=>updateDevice({lifecycle:selected?.lifecycle==='active'?'disabled':'active'}))">{{ selected.lifecycle==='active'?'停用':'启用' }}</button>
          <button type="button" :disabled="busy" @click="confirm('确认退役此设备？退役后无法恢复。') && run(()=>updateDevice({lifecycle:'retired'}))">退役</button>
        </form>
        <form class="filterbar lookup" @submit.prevent="run(()=>updateDevice({secret:nextSecret}))">
          <label>新设备密钥（16～72 个 UTF-8 字节）<input v-model="nextSecret" type="password" required autocomplete="new-password"></label>
          <button :disabled="busy || !nextSecret">轮换密钥</button>
          <button type="button" :disabled="busy || selected.revoked" @click="confirm('确认吊销此设备的凭据？') && run(()=>updateDevice({revoke:true}))">吊销凭据</button>
        </form>
      </template>
      <p v-if="configError" role="alert" class="error">接入配置加载失败：{{ configError }}
        <button :disabled="busy" @click="run(() => loadDeviceConfig(selected!.deviceId))">重试接入配置</button>
      </p>
      <div v-show="!configError">
        <DeviceAccess v-if="access" :key="selected.deviceId" @reload="run(() => loadDeviceConfig(selected!.deviceId))" :profile="access" :metrics="deviceModel?.metrics"
          :editable="!!(grant.registerDevices && selected.lifecycle && selected.lifecycle !== 'retired')" :busy="busy"
          @save="profile => run(() => saveAccess(profile))" />
        <h3 v-if="shadow">设备影子</h3>
        <dl v-if="shadow">
          <dt>期望配置</dt><dd>v{{ shadow.version }} · {{ shadow.desired.reportIntervalSeconds ?? '未配置' }}{{ shadow.desired.reportIntervalSeconds ? ' 秒' : '' }}</dd>
          <dt>设备回报</dt><dd>v{{ shadow.reportedVersion }} · {{ shadow.reported.reportIntervalSeconds ?? '暂无' }}{{ shadow.reported.reportIntervalSeconds ? ' 秒' : '' }}</dd>
          <dt>同步状态</dt><dd>{{ shadow.inSync?'已同步':shadow.version?'待同步':'未配置' }}</dd>
        </dl>
        <form v-if="shadow && grant.write && (!selected.lifecycle || selected.lifecycle==='active') && !selected.revoked" class="filterbar lookup" @submit.prevent="run(saveShadow)">
          <label>上报周期（秒）<input v-model.number="desiredSeconds" :disabled="busy" type="number" min="1" max="3600" required></label>
          <button :disabled="busy">保存期望配置</button>
          <button v-if="shadowBase && shadowBase.version !== shadow.version" type="button" :disabled="busy" @click="useLatestShadow">使用最新期望配置</button>
        </form>

      </div>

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
        <p v-if="historyError" role="alert" class="error">测点历史加载失败：{{ historyError }}
          <button :disabled="busy" @click="run(readHistory)">重试历史查询</button>
        </p>
        <p v-if="history" class="muted">{{ history.metric.label }} · {{ history.metric.unit }}<span v-if="alarmFocus!==undefined"> · 告警前后 15 分钟</span></p>
        <MeasurementHistory v-if="history" :points="history.points" :from="window.from" :to="window.to" :unit="history.metric.unit"/>
        <InsightPanel v-for="m in deviceModel.metrics.filter(field=>field.key===metric)" :key="root+selected.deviceId+'/'+m.key"
          :base="root+devicePath(selected.deviceId)+'/insights/'+encodeURIComponent(m.key)" :api="api" :metric="m" :grant="grant"/>
      </template>
    </section>
  </template>

  <DeviceAlarms v-if="visitedAlarms" v-show="tab==='alarms'" :request="request" :grant="grant" :busy="busy"
    ref="alarmPanel" :models="models" :definition="definition" :load-models="ensureModels" :more-models="hasMore" @more-models="run(loadMore)" :run="run"
    @message="message=$event" @history="alarm => run(() => openAlarmHistory(alarm))" />
</template>

<style scoped>
.fleet-tabs { margin-bottom: 16px; }
.fleet-tabs svg, h3 svg { vertical-align: middle; }
h3 svg { width: 17px; }
</style>
