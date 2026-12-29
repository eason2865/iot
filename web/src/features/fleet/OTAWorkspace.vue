<script setup lang="ts">
import { can } from "../../permissions";
import RecordTable from "../../RecordTable.vue";
import { stamp } from "../../workspace";
import PendingSubmissions from "./PendingSubmissions.vue";
import { useJournal } from "./useJournal";
import { tr } from "../../i18n.ts";
import { computed, onMounted, watch } from "vue";
import { maxDevices, maxBatchMinutes, otaStates as states } from "./ota";
import type { Request } from "../../request";
import { useAction, useWorkspaceActions } from "../../composables/workspaceActions";
import { useFirmwareUpload } from "./useFirmwareUpload";
import { useRollout } from "./useRollout";
const props = withDefaults(
  defineProps<{
    jobId?: string;
    api: Request;
    base: string;
    grant: import("../../workspace").Grant;
    uploadOrigin?: string;
    refreshKey: number;
    modelLabel?: (id: string) => string;
  }>(),
  { modelLabel: (id: string) => id },
);

const {
  request,
  busy,
  run: act,
  failure: error,
  message: notice,
  signal,
} = useWorkspaceActions(props.api, props.base + "/ota/");
const { entries, journal } = useJournal(props.base + "/ota/jobs", props.api, signal);
const {
  busy: firmwareBusy, run: manageFirmware, failure: firmwareError, message: firmwareNotice,
} = useAction(signal);
const { releases, nextFirmware, loadFirmware, file, imageFile, upload, publish } =
  useFirmwareUpload(request, props.uploadOrigin, signal, firmwareNotice);
const {
  jobs,
  detail,
  nextJob,
  nextInventory,
  selection,
  options,
  devices,
  eligible,
  batchByDevice, toggleDevice, devicePrefix,
  batchSize,
  failureLimit,
  timeout,
  inventoryBusy, inventoryError, loadInventory,
  loadJobs,
  open,
  refreshJobs,
  create,
  control,
} = useRollout(request, releases, notice, journal, signal, props.jobId);

const refreshDisabled = computed(() => busy.value || firmwareBusy.value || inventoryBusy.value);
function refresh() {
  if (refreshDisabled.value) return;
  void act(refreshJobs);
  // Keep the loaded pages and ordered selection together while editing a rollout.
  if (!props.jobId && !selection.value) {
    void manageFirmware(() => loadFirmware());
  }
}
function searchInventory() {
  void loadInventory();
}
watch(selection, searchInventory);
defineExpose({ refreshDisabled });
onMounted(refresh);
watch(() => props.refreshKey, refresh);
</script>
<template>
  <p v-if="error" role="alert" class="error">{{ error }}</p>
  <p v-if="notice" role="status">{{ notice }}</p>
  <p v-if="jobId && busy" role="status">{{ tr('正在读取发布任务…') }}</p>
  <section v-if="!jobId" class="ota-panel">
    <h2>{{ tr('OTA 固件升级') }}</h2>
    <PendingSubmissions v-if="can(grant,'ota:publish')" :entries="entries" :journal="journal" :busy="busy" @inspect="item => act(() => open(item.id))" />
    <p v-if="firmwareError" role="alert" class="error">{{ firmwareError }}</p>
    <p v-if="firmwareNotice" role="status">{{ firmwareNotice }}</p>
    <form v-if="can(grant,'ota:firmware')" class="filterbar lookup" @submit.prevent="manageFirmware(publish)">
      <label
        >{{ tr('签名固件清单（JSON）') }}<input
          type="file"
          :disabled="firmwareBusy"
          accept=".json,application/json"
          @change="file = ($event.target as HTMLInputElement).files?.[0]"
      /></label>
      <label v-if="uploadOrigin"
        ><input type="checkbox" :disabled="firmwareBusy" v-model="upload" />{{ tr('同时上传固件文件') }}</label
      >
      <template v-if="upload"
        ><label
          >{{ tr('固件文件') }}<input
            type="file"
            :disabled="firmwareBusy"
            required
            @change="imageFile = ($event.target as HTMLInputElement).files?.[0]" /></label
      ></template>
      <button :disabled="firmwareBusy || !file">
        {{ upload ? tr('上传并登记') : tr('验签并登记') }}
      </button>
    </form>
    <RecordTable v-if="releases.length">
      <thead>
        <tr>
          <th>{{ tr('产品') }}</th>
          <th>{{ tr('硬件型号') }}</th>
          <th>{{ tr('源版本') }}</th>
          <th>{{ tr('目标版本') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="e in releases" :key="e.id">
          <td>{{ modelLabel(e.firmware.product) }}</td>
          <td>{{ e.firmware.hardware }}</td>
          <td>{{ e.firmware.fromVersion }}</td>
          <td>{{ e.firmware.version }}</td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-else class="muted">{{ tr('暂无已登记的固件。') }}</p>
    <button v-if="nextFirmware" :disabled="firmwareBusy" @click="manageFirmware(() => loadFirmware(true))">
      {{ tr('加载更多固件') }}
    </button>
    <p v-if="inventoryError" role="alert" class="error">{{ inventoryError }}</p>
    <form v-if="can(grant,'ota:publish') && options.length" @submit.prevent="!refreshDisabled && act(create)">
      <h3>{{ tr('分批升级') }}</h3>
      <div class="filterbar lookup">
        <label
          >{{ tr('目标固件') }}<select :disabled="refreshDisabled" v-model="selection" required>
            <option value="">{{ tr('选择固件') }}</option>
            <option v-for="e in options" :key="e.id" :value="e.id">
              {{ modelLabel(e.firmware.product) }} · {{ e.firmware.hardware }} ·
              {{ e.firmware.fromVersion }} → {{ e.firmware.version }}
            </option>
          </select></label
        >
        <label
          >{{ tr('每批台数') }}<input
            type="number"
            :disabled="refreshDisabled"
            min="1"
            :max="maxDevices"
            required
            v-model.number="batchSize" /></label
        ><label
          >{{ tr('每批失败几台暂停') }}<input
            type="number"
            :disabled="refreshDisabled"
            min="1"
            :max="batchSize"
            required
            v-model.number="failureLimit" /></label
        ><label
          >{{ tr('批次时限（分钟）') }}<input
            type="number"
            :disabled="refreshDisabled"
            min="1"
            :max="maxBatchMinutes"
            required
            v-model.number="timeout"
        /></label>
      </div>
      <fieldset v-if="selection" :disabled="refreshDisabled">
        <legend>{{ tr('兼容设备（按勾选顺序分批）') }}</legend>
        <label>{{ tr("设备 ID 前缀") }}
          <input v-model="devicePrefix" @keydown.enter.prevent="searchInventory" />
        </label>
        <button type="button" @click="searchInventory">{{ tr("筛选兼容设备") }}</button>
        <button v-if="devices.length" type="button" @click="devices = []">{{ tr("清空所选设备") }}</button>
        <p v-if="devices.length" style="overflow-wrap: anywhere">{{ devices.join(" · ") }}</p>
        <label v-for="d in eligible" :key="d.device"
          ><input type="checkbox"  :checked="batchByDevice.has(d.device)" :value="d.device" @change="toggleDevice(d.device)" /> {{ d.device }} ·
          {{ d.version }}
          <small v-if="batchByDevice.has(d.device)"
            >{{ tr('第') }}
            {{ batchByDevice.get(d.device) }}
            {{ tr('批') }}</small
          ></label
        >
        <p v-if="!inventoryBusy && !inventoryError && !eligible.length">{{ tr('本页没有已上报兼容型号与源版本的终端。') }}</p>
        <button
          v-if="nextInventory"
          type="button"
          :disabled="refreshDisabled"
          @click="loadInventory({ more: true })"
        >
          {{ tr('加载更多设备') }}
        </button>
      </fieldset>
      <button :disabled="refreshDisabled || !devices.length || devices.length > maxDevices">
        {{ tr('发布到') }} {{ devices.length }} {{ tr('台设备') }}
      </button>
    </form>
    <h3>{{ tr('发布任务') }}</h3>
    <button :disabled="busy || inventoryBusy" @click="act(refreshJobs)">{{ tr('刷新状态') }}</button>
    <RecordTable v-if="jobs.length">
      <thead>
        <tr>
          <th>{{ tr('产品 / 固件') }}</th>
          <th>{{ tr('创建时间') }}</th>
          <th>{{ tr('当前批次') }}</th>
          <th>{{ tr('状态') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="j in jobs" :key="j.id">
          <td>
            <button :disabled="busy" @click="act(() => open(j.id))">
              {{ modelLabel(j.product) }} · {{ j.version }}
            </button>
          </td>
          <td>{{ stamp(j.createdAt) }}</td>
          <td>{{ j.batch }}</td>
          <td>{{ states[j.status] }}</td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-else class="muted">{{ tr('暂无发布任务。') }}</p>
    <button v-if="nextJob" :disabled="busy" @click="act(() => loadJobs(true))">{{ tr('加载更多任务') }}</button>
  </section>
  <section v-if="detail" class="ota-panel">
    <h3>
      {{ modelLabel(detail.rollout.product) }} · {{ detail.rollout.version }} ·
      {{ states[detail.rollout.status] }}
    </h3>
    <p class="muted">{{ tr('任务') }} {{ detail.rollout.id }} {{ tr('· 当前第') }} {{ detail.rollout.batch }} {{ tr('批') }}</p>
    <div class="filterbar ota-controls">
      <button
        v-if="can(grant,'ota:pause') && detail.rollout.status === 'running'"
        :disabled="busy"
        @click="act(() => control('pause'))"
      >
        {{ tr('暂停发布') }}</button
      ><button
        v-if="can(grant,'ota:resume') && detail.rollout.status === 'paused'"
        :disabled="busy"
        @click="act(() => control('resume'))"
      >
        {{ tr('继续发布') }}</button
      ><button
        v-if="can(grant,'ota:cancel') && ['running', 'paused'].includes(detail.rollout.status)"
        :disabled="busy"
        @click="act(() => control('cancel'))"
      >
        {{ tr('取消未领取任务') }}
      </button>
    </div>
    <RecordTable>
      <thead>
        <tr>
          <th>{{ tr('设备') }}</th>
          <th>{{ tr('批次') }}</th>
          <th>{{ tr('结果') }}</th>
          <th>{{ tr('说明') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="t in detail.targets" :key="t.device">
          <td>{{ t.device }}</td>
          <td>{{ t.batch }}</td>
          <td>{{ states[t.status] }}</td>
          <td>{{ t.detail || "—" }}</td>
        </tr>
      </tbody>
    </RecordTable>
  </section>
</template>
<style scoped>
.ota-controls:empty { display: none; }
.ota-panel fieldset {
  border: 1px solid var(--line);
  margin: 12px 0;
  padding: 10px;
}
.ota-panel fieldset label {
  display: inline-flex;
  align-items: center;
  margin: 5px 15px 5px 0;
  gap: 6px;
}
.ota-panel fieldset input {
  width: auto;
}
@media (max-width: 960px) {
  .ota-panel fieldset label { max-width: 100%; margin-right: 0; min-height: 40px; }
}
</style>
