<script setup lang="ts">
import { onMounted, watch } from "vue";
import { otaStates as states } from "./ota";
import type { Request } from "../../request";
import { finishReads, useWorkspaceActions } from "./workspaceActions";
import { useFirmwareUpload } from "./useFirmwareUpload";
import { useRollout } from "./useRollout";
const props = withDefaults(
  defineProps<{
    jobId?: string;
    api: Request;
    base: string;
    editable: boolean;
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
const { releases, nextFirmware, loadFirmware, file, imageFile, uploadUrl, upload, publish } =
  useFirmwareUpload(request, props.uploadOrigin, signal, notice);
const {
  jobs,
  detail,
  nextJob,
  nextInventory,
  selection,
  devices,
  eligible,
  batchSize,
  failureLimit,
  timeout,
  loadInventory,
  loadJobs,
  open,
  refreshJobs,
  create,
  control,
} = useRollout(request, releases, notice, props.jobId);

function refresh() {
  // Keep the loaded pages and ordered selection together while editing a rollout.
  if (props.jobId || selection.value) return refreshJobs();
  return finishReads(loadFirmware(), loadInventory(), refreshJobs());
}
defineExpose({ refreshDisabled: busy });
onMounted(() => act(refresh));
watch(
  () => props.refreshKey,
  () => act(refresh),
);
</script>
<template>
  <p v-if="error" role="alert" class="error">{{ error }}</p>
  <p v-if="notice" role="status">{{ notice }}</p>
  <p v-if="jobId && busy" role="status">正在读取发布任务…</p>
  <section v-if="!jobId" class="ota-panel">
    <h2>OTA 固件升级</h2>
    <form v-if="editable" class="filterbar lookup" @submit.prevent="act(publish)">
      <label
        >签名固件清单（JSON）<input
          type="file"
          :disabled="busy"
          accept=".json,application/json"
          @change="file = ($event.target as HTMLInputElement).files?.[0]"
      /></label>
      <label v-if="uploadOrigin"
        ><input type="checkbox" :disabled="busy" v-model="upload" />同时上传固件文件</label
      >
      <template v-if="upload"
        ><label
          >固件文件<input
            type="file"
            :disabled="busy"
            required
            @change="imageFile = ($event.target as HTMLInputElement).files?.[0]" /></label
        ><label
          >对象存储预签名 PUT 地址<input
            v-model.trim="uploadUrl"
            :disabled="busy"
            type="url"
            required
            autocomplete="off" /></label
      ></template>
      <button :disabled="busy || !file">
        {{ upload ? "上传并登记" : "验签并登记" }}
      </button>
    </form>
    <table v-if="releases.length">
      <thead>
        <tr>
          <th>产品</th>
          <th>硬件型号</th>
          <th>源版本</th>
          <th>目标版本</th>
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
    </table>
    <p v-else class="muted">暂无已登记的固件。</p>
    <button v-if="nextFirmware" :disabled="busy" @click="act(() => loadFirmware(true))">
      加载更多固件
    </button>
    <form v-if="editable && releases.length" @submit.prevent="act(create)">
      <h3>分批升级</h3>
      <div class="filterbar lookup">
        <label
          >目标固件<select :disabled="busy" v-model="selection" required>
            <option value="">选择固件</option>
            <option v-for="e in releases" :key="e.id" :value="e.id">
              {{ modelLabel(e.firmware.product) }} · {{ e.firmware.hardware }} ·
              {{ e.firmware.fromVersion }} → {{ e.firmware.version }}
            </option>
          </select></label
        >
        <label
          >每批台数<input
            type="number"
            :disabled="busy"
            min="1"
            max="500"
            required
            v-model.number="batchSize" /></label
        ><label
          >每批失败几台暂停<input
            type="number"
            :disabled="busy"
            min="1"
            :max="batchSize"
            required
            v-model.number="failureLimit" /></label
        ><label
          >批次时限（分钟）<input
            type="number"
            :disabled="busy"
            min="1"
            max="10080"
            required
            v-model.number="timeout"
        /></label>
      </div>
      <fieldset v-if="selection" :disabled="busy">
        <legend>兼容设备（按勾选顺序分批）</legend>
        <label v-for="d in eligible" :key="d.device"
          ><input type="checkbox" v-model="devices" :value="d.device" /> {{ d.device }} ·
          {{ d.version }}
          <small v-if="devices.includes(d.device)"
            >第
            {{ Math.floor(devices.indexOf(d.device) / batchSize) + 1 }}
            批</small
          ></label
        >
        <p v-if="!eligible.length">本页没有已上报兼容型号与源版本的终端。</p>
        <button
          v-if="nextInventory"
          type="button"
          :disabled="busy"
          @click="act(() => loadInventory(true))"
        >
          加载更多设备
        </button>
      </fieldset>
      <button :disabled="busy || !devices.length || devices.length > 500">
        发布到 {{ devices.length }} 台设备
      </button>
    </form>
    <h3>发布任务</h3>
    <button :disabled="busy" @click="act(refreshJobs)">刷新状态</button>
    <table v-if="jobs.length">
      <thead>
        <tr>
          <th>产品 / 固件</th>
          <th>创建时间</th>
          <th>当前批次</th>
          <th>状态</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="j in jobs" :key="j.id">
          <td>
            <button :disabled="busy" @click="act(() => open(j.id))">
              {{ modelLabel(j.product) }} · {{ j.version }}
            </button>
          </td>
          <td>{{ new Date(j.createdAt).toLocaleString() }}</td>
          <td>{{ j.batch }}</td>
          <td>{{ states[j.status] }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="muted">暂无发布任务。</p>
    <button v-if="nextJob" :disabled="busy" @click="act(() => loadJobs(true))">加载更多任务</button>
  </section>
  <section v-if="detail" class="ota-panel">
    <h3>
      {{ modelLabel(detail.rollout.product) }} · {{ detail.rollout.version }} ·
      {{ states[detail.rollout.status] }}
    </h3>
    <p class="muted">任务 {{ detail.rollout.id }} · 当前第 {{ detail.rollout.batch }} 批</p>
    <div v-if="editable" class="filterbar">
      <button
        v-if="detail.rollout.status === 'running'"
        :disabled="busy"
        @click="act(() => control('pause'))"
      >
        暂停发布</button
      ><button
        v-if="detail.rollout.status === 'paused'"
        :disabled="busy"
        @click="act(() => control('resume'))"
      >
        继续发布</button
      ><button
        v-if="['running', 'paused'].includes(detail.rollout.status)"
        :disabled="busy"
        @click="act(() => control('cancel'))"
      >
        取消未领取任务
      </button>
    </div>
    <table>
      <thead>
        <tr>
          <th>设备</th>
          <th>批次</th>
          <th>结果</th>
          <th>说明</th>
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
    </table>
  </section>
</template>
<style scoped>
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
</style>
