<script setup lang="ts">
import PendingSubmissions from "./PendingSubmissions.vue";
import { useJournal } from "./useJournal";
import { locale, tr } from "../../i18n.ts";
import { computed, nextTick, onMounted, ref, watch } from "vue";
import { useCursorPage } from "./cursorPage";
import { Archive, Activity, BellRing, Cpu, Download, Layers3 } from "@lucide/vue";
import DevicePanels from "./DevicePanels.vue";
import DeviceFirmware from "./DeviceFirmware.vue";
import OTAWorkspace from "./OTAWorkspace.vue";
import type { Alarm, Model, Site } from "./types";
import { refreshAfterCommit, useWorkspaceActions } from "./workspaceActions";
import { useDeviceList } from "./useDeviceList";
import { useDeviceSelection } from "./useDeviceSelection";
import DeviceAlarms from "./DeviceAlarms.vue";
import { modelLabelFor, useModelCatalog } from "./modelCatalog";
import ProductModels from "./ProductModels.vue";
import EnergySites from "./EnergySites.vue";
import { messageOf, type Grant } from "../../workspace";
import type { Request } from "../../request";

const props = defineProps<{
  tenant: string;
  deviceId: string;
  initialTab: string | null;
  uploadOrigin?: string;
  grant: Grant;
  api: Request;
  refreshKey: number;
}>();
const emit = defineEmits<{ navigate: [device: string, tab: string] }>();
const root = "/tenants/" + encodeURIComponent(props.tenant) + "/fleet";
const tab = ref<"archives" | "sites" | "models" | "devices" | "alarms" | "ota">("devices");
const { entries, journal } = useJournal(root + "/models");
const { request, run, busy, failure, message, signal } = useWorkspaceActions(props.api, root);
const { items: archives, next: nextArchive, load: loadArchives } = useCursorPage<{
  key: string; samples: string; bytes: string; firstAt: string; lastAt: string; verifiedAt: string;
}>(request, "/archives");
const { models, hasMore, definition, ensureModels, loadMore, refreshModels, publish } =
  useModelCatalog(request, journal);
const {
  devices,
  site,
  product,
  productOptions,
  csv,
  csvInput,
  hasNext,
  loadDevices,
  applyDeviceFilters,
  importDevices,
} = useDeviceList(request, models, message);
const {
  selected,
  deviceModel,
  siteEdit,
  siteConflict,
  secretConflict,
  resetSite,
  resetSecret,
  nextSecret,
  alarm,
  selectionKey,
  clearSelection,
  selectDevice,
  refreshDevice,
  updateDevice,
} = useDeviceSelection(request, definition, loadDevices, message);
const inspectedModel = ref<Model>();
const energyModels = ref<Model[]>([]);
const moreSites = ref(false);
const alarmPanel = ref<InstanceType<typeof DeviceAlarms>>();
const otaPanel = ref<InstanceType<typeof OTAWorkspace>>();
const visitedAlarms = ref(false);
const sites = ref<Site[]>([]);
const confirm = (text: string) => globalThis.confirm(text);
const labels: Record<string, string> = { active: tr('启用'), disabled: tr('停用'), retired: tr('退役') };
const date = (value?: string) =>
  value ? new Date(value).toLocaleString(locale, { hour12: false }) : "—";
const modelLabel = (id: string, version?: number) => modelLabelFor(models.value, id, version);
const alarmsBusy = computed(() => alarmPanel.value?.refreshDisabled);
defineExpose({
  refreshDisabled: computed(() => busy.value || otaPanel.value?.refreshDisabled ||
    (tab.value === "alarms" && alarmsBusy.value)),
});
async function openTab(next: typeof tab.value) {
  tab.value = next;
  emit("navigate", selected.value?.deviceId ?? props.deviceId, next);
  if (next === "archives") await loadArchives();
  if (next === "models") await ensureModels();
  if (next === "sites") {
    await loadSites();
    energyModels.value = await Promise.all(
      ["energy-storage", "virtual-power-plant"].map((id) => definition(id, 1)),
    );
  }
  if (next === "devices") {
    await loadDevices();
    if (!selected.value && props.deviceId) await selectDevice(props.deviceId);
    else await refreshDevice();
  }
  if (next === "alarms") {
    visitedAlarms.value = true;
    await nextTick();
    alarmPanel.value?.load();
  }
}

async function openSiteDevices(siteId: string) {
  clearSelection();
  tab.value = "devices";
  emit("navigate", "", "devices");
  await applyDeviceFilters(siteId);
}

async function loadSites(more = false) {
  const last = more && sites.value[sites.value.length - 1];
  const query = last
    ? "?" + new URLSearchParams({ afterSite: last.siteId, afterProduct: last.productId })
    : "";
  const page = await request<{ items: Site[]; hasMore: boolean }>("/sites" + query);
  sites.value = more ? [...sites.value, ...page.items] : page.items;
  moreSites.value = page.hasMore;
}
async function publishModel(model: Omit<Model, "version">) {
  const version = await publish(model);
  inspectedModel.value = undefined;
  message.value = tr('物模型已发布 · v') + version;
  await refreshAfterCommit(refreshModels);
}
onMounted(() => {
  void ensureModels().catch((error) => {
    if (!signal.aborted && tab.value === "devices") failure.value = messageOf(error);
  });
  void run(async () => {
    const initial = props.initialTab;
    await openTab(initial === "archives" || initial === "sites" || initial === "alarms" || initial === "models" || initial === "ota" ? initial : "devices");
  });
});

watch(
  () => props.refreshKey,
  () =>
    run(async () => {
      if (tab.value === "models") return refreshModels();
      if (tab.value === "alarms") {
        alarmPanel.value?.load(true);
        return;
      }
      await openTab(tab.value);
    }),
);

async function openAlarmHistory(alarm: Alarm) {
  tab.value = "devices";
  await applyDeviceFilters("");
  await selectDevice(alarm.deviceId, alarm);
  emit("navigate", alarm.deviceId, "devices");
}
</script>

<template>
  <div class="tabs fleet-tabs">
    <button
      :aria-pressed="tab === 'devices'"
      :disabled="busy"
      @click="run(() => openTab('devices'))"
    >
      <Cpu />{{ tr('设备与影子') }}
    </button>
    <button :aria-pressed="tab === 'models'" :disabled="busy" @click="run(() => openTab('models'))">
      <Layers3 />{{ tr('产品物模型') }}
    </button>
    <button :aria-pressed="tab === 'alarms'" :disabled="busy" @click="run(() => openTab('alarms'))">
      <BellRing />{{ tr('设备告警') }}
    </button>
    <button :aria-pressed="tab === 'ota'" :disabled="busy" @click="run(() => openTab('ota'))">
      <Download />{{ tr('OTA 固件升级') }}
    </button>
    <button :aria-pressed="tab === 'archives'" :disabled="busy" @click="run(() => openTab('archives'))">
      <Archive />{{ tr('遥测归档') }}
    </button>
    <button :aria-pressed="tab === 'sites'" :disabled="busy" @click="run(() => openTab('sites'))">
      <Activity />{{ tr('能源站点') }}
    </button>
  </div>
  <p v-if="failure" role="alert" class="error">{{ failure }}</p>
  <p v-if="message" role="status">{{ message }}</p>

  <section v-if="tab === 'archives'">
    <h2>{{ tr('已核验的遥测归档') }}</h2>
    <p v-if="!archives.length && !busy && !failure">{{ tr('当前租户暂无归档记录') }}</p>
    <div v-if="archives.length" style="overflow-x: auto">
      <table>
        <thead><tr><th>{{ tr('收件时间范围') }}</th><th>{{ tr('样本数') }}</th><th>{{ tr('压缩大小') }}</th><th>{{ tr('核验时间') }}</th><th>{{ tr('对象路径') }}</th></tr></thead>
        <tbody>
          <tr v-for="row in archives" :key="row.key">
            <td>{{ new Date(row.firstAt).toLocaleString(locale) }} – {{ new Date(row.lastAt).toLocaleString(locale) }}</td>
            <td>{{ Number(row.samples).toLocaleString(locale) }}</td>
            <td>{{ (Number(row.bytes) / 1024).toFixed(1) }} KiB</td>
            <td>{{ new Date(row.verifiedAt).toLocaleString(locale) }}</td>
            <td><code style="overflow-wrap: anywhere">{{ row.key }}</code></td>
          </tr>
        </tbody>
      </table>
    </div>
    <button v-if="nextArchive" :disabled="busy" @click="run(() => loadArchives(true))">{{ tr('加载更多') }}</button>
  </section>
  <OTAWorkspace
    ref="otaPanel"
    v-if="tab === 'ota'"
    :model-label="modelLabel"
    :upload-origin="uploadOrigin"
    :key="root"
    :base="root"
    :api="api"
    :editable="!!(grant.write && grant.registerDevices)"
    :refresh-key="refreshKey"
  />
  <PendingSubmissions v-if="tab === 'models' && grant.registerDevices" :entries="entries" :journal="journal" :busy="busy"
    @inspect="item => run(async () => { inspectedModel = await definition(item.id, item.version!) })" />
  <ProductModels
    v-if="tab === 'models'"
    :models="models"
    :more="hasMore"
    @more="run(loadMore)"
    :detail="inspectedModel"
    @inspect="
      (m) =>
        run(async () => {
          inspectedModel = await definition(m.id, m.version);
        })
    "
    :busy="busy"
    :editable="!!grant.registerDevices"
    @publish="(model) => run(() => publishModel(model))"
  />
  <EnergySites
    v-if="tab === 'sites'"
    :models="energyModels"
    :sites="sites"
    :more="moreSites"
    :busy="busy"
    @more="run(() => loadSites(true))"
    @devices="(id) => run(() => openSiteDevices(id))"
  />

  <div v-show="tab === 'devices'">
    <form class="filterbar lookup" @submit.prevent="run(applyDeviceFilters)">
      <label>{{ tr('站点') }}<input v-model="site" :placeholder="tr('完整站点 ID')" /></label>
      <label
        >{{ tr('产品') }}<input v-model.trim="product" list="fleet-product-ids" :placeholder="tr('全部或完整产品 ID')"
      /></label>
      <datalist id="fleet-product-ids">
        <option v-for="[id, label] in productOptions" :key="id" :value="id">{{ label }}</option>
      </datalist>
      <button :disabled="busy">{{ tr('筛选') }}</button>
    </form>
    <form
      v-if="grant.registerDevices"
      class="filterbar lookup"
      @submit.prevent="run(importDevices)"
    >
      <label
        >{{ tr('批量导入 CSV') }}<input
          ref="csvInput"
          type="file"
          :disabled="busy"
          accept=".csv,text/csv"
          @change="csv = ($event.target as HTMLInputElement).files?.[0]"
      /></label>
      <button :disabled="busy || !csv">{{ tr('导入') }}</button>
      <small class="muted">{{ tr('表头 deviceId,productId,siteId,secret · 每次最多 20 台') }}</small>
    </form>
    <section class="grid">
      <table v-if="devices.length">
        <thead>
          <tr>
            <th>{{ tr('设备') }}</th>
            <th>{{ tr('产品') }}</th>
            <th>{{ tr('站点') }}</th>
            <th>{{ tr('状态') }}</th>
            <th>{{ tr('最近上报') }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="d in devices" :key="d.deviceId">
            <td>
              <button class="record-button" :disabled="busy" @click="run(async () => { await selectDevice(d); emit('navigate', d.deviceId, 'devices'); })">
                {{ d.deviceId }}
              </button>
            </td>
            <td>
              {{ modelLabel(d.productId, d.modelVersion)
              }}<span v-if="d.modelVersion"> · v{{ d.modelVersion }}</span>
            </td>
            <td>{{ d.siteId || "—" }}</td>
            <td>{{ labels[d.lifecycle] }}{{ d.revoked ? tr(' · 凭据已吊销') : "" }}</td>
            <td>{{ date(d.lastSeenAt) }}</td>
          </tr>
        </tbody>
      </table>
      <p v-else class="empty">{{ tr('暂无匹配的设备') }}</p>
      <button v-if="hasNext" :disabled="busy" @click="run(() => loadDevices(true))">
        {{ tr('加载更多') }}
      </button>
    </section>

    <section v-if="selected">
      <h2>{{ selected.deviceId }}</h2>
      <p v-if="deviceModel" class="muted">{{ deviceModel.label }} · v{{ deviceModel.version }}</p>
      <DeviceFirmware
        v-if="deviceModel?.supportsOta"
        :key="selected.deviceId"
        :api="api"
        :tenant="tenant"
        :device="selected.deviceId"
        :refresh-key="refreshKey"
      />
      <template
        v-if="grant.registerDevices && selected.lifecycle && selected.lifecycle !== 'retired'"
      >
        <p v-if="siteConflict" role="status">
          {{ tr('设备台账已更新，当前站点为') }} {{ selected.siteId || tr('未分配') }}{{ tr('。草稿仍基于旧版本。') }}
          <button :disabled="busy" @click="resetSite">{{ tr('放弃草稿，使用最新台账') }}</button>
        </p>
        <form
          class="filterbar lookup"
          @submit.prevent="run(() => updateDevice({ siteId: siteEdit.trim() }))"
        >
          <label>{{ tr('所属站点') }}<input v-model="siteEdit" :disabled="busy" maxlength="64" /></label
          ><button :disabled="busy">{{ tr('保存站点') }}</button>
          <button
            type="button"
            :disabled="busy"
            @click="
              run(() =>
                updateDevice({
                  lifecycle: selected?.lifecycle === 'active' ? 'disabled' : 'active',
                }),
              )
            "
          >
            {{ selected.lifecycle === "active" ? tr('停用') : tr('启用') }}
          </button>
          <button
            type="button"
            :disabled="busy"
            @click="
              confirm(tr('确认退役此设备？退役后无法恢复。')) &&
              run(() => updateDevice({ lifecycle: 'retired' }))
            "
          >
            {{ tr('退役') }}
          </button>
        </form>
        <p v-if="secretConflict" role="status">
          {{ tr('设备台账已更新，密钥草稿仍基于旧版本。') }}
          <button :disabled="busy" @click="resetSecret">{{ tr('放弃密钥草稿') }}</button>
        </p>
        <form
          class="filterbar lookup"
          @submit.prevent="run(() => updateDevice({ secret: nextSecret }))"
        >
          <label
            >{{ tr('新设备密钥（16～72 个 UTF-8 字节）') }}<input
              v-model="nextSecret"
              :disabled="busy"
              type="password"
              required
              autocomplete="new-password"
          /></label>
          <button :disabled="busy || !nextSecret">{{ tr('轮换密钥') }}</button>
          <button
            type="button"
            :disabled="busy || selected.revoked"
            @click="confirm(tr('确认吊销此设备的凭据？')) && run(() => updateDevice({ revoke: true }))"
          >
            {{ tr('吊销凭据') }}
          </button>
        </form>
      </template>
      <DevicePanels
        :key="selectionKey"
        :selected="selected"
        :refresh-key="refreshKey"
        :device-model="deviceModel"
        :alarm="alarm"
        :tenant="tenant"
        :root="root"
        :grant="grant"
        :api="api"
        :request="request"
        :busy="busy"
        :run="run"
        @message="message = $event"
      />
    </section>
  </div>

  <DeviceAlarms
    v-if="visitedAlarms"
    v-show="tab === 'alarms'"
    :request="request"
    :grant="grant"
    :signal="signal"
    ref="alarmPanel"
    :models="models"
    :definition="definition"
    :load-models="ensureModels"
    :more-models="hasMore"
    :load-more-models="loadMore"
    @history="(alarm) => run(() => openAlarmHistory(alarm))"
  />
</template>

<style scoped>
.fleet-tabs {
  margin-bottom: 16px;
}
.fleet-tabs svg {
  vertical-align: middle;
}
</style>