<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { otaStates as states } from "./ota";
import type { Request } from "../../request";
type Firmware = {
  product: string;
  hardware: string;
  fromVersion: string;
  version: string;
  url: string;
  sha256: string;
  size: string;
  signature: string;
};
type Entry = { id: string; firmware: Firmware };
type Device = {
  device: string;
  product: string;
  hardware: string;
  version: string;
};
type Job = {
  id: string;
  product: string;
  version: string;
  status: string;
  batch: number;
  revision: number;
  createdAt: string;
  firmwareId: string;
};
type Target = { device: string; batch: number; status: string; detail: string };
type Detail = { rollout: Job; targets: Target[] };
const props = withDefaults(defineProps<{
  jobId?: string;
  api: Request;
  base: string;
  editable: boolean;
  uploadOrigin?: string;
  refreshKey: number;
  modelLabel?: (id: string) => string;
}>(), { modelLabel: (id: string) => id });
const releases = ref<Entry[]>([]),
  inventory = ref<Device[]>([]),
  jobs = ref<Job[]>([]),
  detail = ref<Detail>();
const cursors = ref({ firmware: "", inventory: "", jobs: "" });
const imageFile = ref<File>(),
  uploadUrl = ref(""),
  upload = ref(false);
const file = ref<File>(),
  selection = ref(""),
  devices = ref<string[]>([]);
const batchSize = ref(1),
  failureLimit = ref(1),
  timeout = ref(60),
  busy = ref(false),
  error = ref(""),
  notice = ref("");
const picked = computed(
  () => releases.value.find((r) => r.id === selection.value)?.firmware,
);
const eligible = computed(() =>
  inventory.value.filter(
    (d) =>
      picked.value &&
      d.product === picked.value.product &&
      d.hardware === picked.value.hardware &&
      d.version === picked.value.fromVersion,
  ),
);
watch(selection, () => {
  devices.value = [];
});
let retryId = "",
  priorRequest = "";
async function act(fn: () => Promise<void>) {
  if (busy.value) return;
  busy.value = true;
  error.value = notice.value = "";
  try {
    await fn();
  } catch (e) {
    error.value = (e as Error).message;
  } finally {
    busy.value = false;
  }
}
function request<T>(path: string, method = "GET", body?: unknown) {
  return props.api<T>(props.base + "/ota/" + path, method, body);
}
async function page(k: "firmware" | "inventory" | "jobs", more = false) {
  const params = more ? "?after=" + encodeURIComponent(cursors.value[k]) : "";
  const data = await request<{ items: (Entry | Device | Job)[]; next: string }>(
    k + params,
  );
  if (k === "firmware")
    releases.value = [
      ...(more ? releases.value : []),
      ...(data.items as Entry[]),
    ];
  if (k === "inventory")
    inventory.value = [
      ...(more ? inventory.value : []),
      ...(data.items as Device[]),
    ];
  if (k === "jobs")
    jobs.value = [...(more ? jobs.value : []), ...(data.items as Job[])];
  cursors.value[k] = data.next;
}
async function open(id: string) {
  detail.value = await request<Detail>("jobs/" + encodeURIComponent(id));
}
async function refreshJobs() {
  await page("jobs");
  if (detail.value) await open(detail.value.rollout.id);
}
async function refresh() {
  if (props.jobId) return open(props.jobId);
  // Keep the loaded pages and ordered selection together while editing a rollout.
  if (selection.value) return refreshJobs();
  await Promise.all([page("firmware"), page("inventory"), refreshJobs()]);
}
async function publish() {
  if (!file.value) return;
  if (file.value.size > 32768) throw Error("清单超过 32 KiB");
  const manifest = JSON.parse(await file.value.text());
  if (upload.value) {
    const image = imageFile.value;
    if (
      !image ||
      image.size !== Number(manifest.size) ||
      !/^[0-9a-f]{64}$/.test(manifest.sha256)
    )
      throw Error("固件文件长度或清单摘要无效");
    const destination = new URL(uploadUrl.value);
    if (
      !props.uploadOrigin ||
      destination.origin !== new URL(props.uploadOrigin).origin ||
      destination.protocol !== "https:" ||
      destination.username ||
      destination.password
    )
      throw Error("上传地址须属于配置的对象存储域名");
    const checksum = btoa(
      String.fromCharCode(
        ...(manifest.sha256.match(/../g) as string[]).map((h) =>
          parseInt(h, 16),
        ),
      ),
    );
    const res = await fetch(destination, {
      method: "PUT",
      body: image,
      credentials: "omit",
      referrerPolicy: "no-referrer",
      redirect: "error",
      headers: { "x-amz-checksum-sha256": checksum, "If-None-Match": "*" },
    });
    if (!res.ok)
      throw Error(
        "固件上传失败（HTTP " +
          res.status +
          "）。请核对上传地址、对象是否已存在及校验和。",
      );
    upload.value = false;
    uploadUrl.value = "";
    imageFile.value = undefined;
  }
  await request("firmware", "POST", manifest);
  await page("firmware");
  notice.value = "固件清单已验签并登记";
}
async function create() {
  if (!devices.value.length) return;
  const spec = {
    firmwareId: selection.value,
    devices: devices.value,
    batchSize: batchSize.value,
    failureLimit: failureLimit.value,
    batchTimeoutMinutes: timeout.value,
  };
  if (
    !confirm(
      "为所选 " +
        devices.value.length +
        " 台设备分批发布固件 " +
        picked.value?.version +
        "？",
    )
  )
    return;
  const fingerprint = JSON.stringify(spec);
  if (fingerprint !== priorRequest) {
    retryId = crypto.randomUUID();
    priorRequest = fingerprint;
  }
  await request("jobs", "POST", { id: retryId, ...spec });
  await open(retryId);
  await page("jobs");
  devices.value = [];
  retryId = priorRequest = "";
  notice.value = "发布任务已创建";
}
async function control(action: string) {
  const j = detail.value?.rollout;
  if (!j) return;
  if (
    !confirm(
      (
        {
          pause: "暂停领取新任务？",
          resume: "确认已检查失败原因，继续发布？",
          cancel: "取消未领取的升级？已领取的设备将继续上报结果。",
        } as Record<string, string>
      )[action],
    )
  )
    return;
  await request("jobs/" + j.id + "/control", "POST", {
    action,
    revision: j.revision,
  });
  await open(j.id);
  if (!props.jobId) await page("jobs");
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
    <form
      v-if="editable"
      class="filterbar lookup"
      @submit.prevent="act(publish)"
    >
      <label
        >签名固件清单（JSON）<input
          type="file"
          accept=".json,application/json"
          @change="file = ($event.target as HTMLInputElement).files?.[0]"
      /></label>
      <label v-if="uploadOrigin"
        ><input type="checkbox" v-model="upload" />同时上传固件文件</label
      >
      <template v-if="upload"
        ><label
          >固件文件<input
            type="file"
            required
            @change="
              imageFile = ($event.target as HTMLInputElement).files?.[0]
            " /></label
        ><label
          >对象存储预签名 PUT 地址<input
            v-model.trim="uploadUrl"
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
    <button
      v-if="cursors.firmware"
      :disabled="busy"
      @click="act(() => page('firmware', true))"
    >
      加载更多固件
    </button>
    <form v-if="editable && releases.length" @submit.prevent="act(create)">
      <h3>分批升级</h3>
      <div class="filterbar lookup">
        <label
          >目标固件<select v-model="selection" required>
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
            min="1"
            max="500"
            required
            v-model.number="batchSize" /></label
        ><label
          >每批失败几台暂停<input
            type="number"
            min="1"
            :max="batchSize"
            required
            v-model.number="failureLimit" /></label
        ><label
          >批次时限（分钟）<input
            type="number"
            min="1"
            max="10080"
            required
            v-model.number="timeout"
        /></label>
      </div>
      <fieldset v-if="selection">
        <legend>兼容设备（按勾选顺序分批）</legend>
        <label v-for="d in eligible" :key="d.device"
          ><input type="checkbox" v-model="devices" :value="d.device" />
          {{ d.device }} · {{ d.version }}
          <small v-if="devices.includes(d.device)"
            >第
            {{ Math.floor(devices.indexOf(d.device) / batchSize) + 1 }}
            批</small
          ></label
        >
        <p v-if="!eligible.length">本页没有已上报兼容型号与源版本的终端。</p>
        <button
          v-if="cursors.inventory"
          type="button"
          :disabled="busy"
          @click="act(() => page('inventory', true))"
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
    <button
      v-if="cursors.jobs"
      :disabled="busy"
      @click="act(() => page('jobs', true))"
    >
      加载更多任务
    </button>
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
