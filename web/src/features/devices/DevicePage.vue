<script setup lang="ts">
import { tr } from "../../i18n.ts";
import { computed, ref, watch } from "vue";
import { Command as CommandIcon, Plus, Search } from "@lucide/vue";
import DeviceFirmware from "../fleet/DeviceFirmware.vue";
import DeviceAccess from "./DeviceAccess.vue";
import { canEditAccess, type AccessProfile } from "./accessProfile";
import { displayModel, modelVersionPath } from "../fleet/modelCatalog";
import type { Device as FleetDevice, Model } from "../fleet/types";
import RegisterDevice from "./RegisterDevice.vue";
import CommandTable from "../commands/CommandTable.vue";
import RecordButton from "../../RecordButton.vue";
import { formatPayload, type Request } from "../../request";
import {
  stamp,
  type CommandRecord,
  type Device,
  type Grant,
  type Page,
} from "../../workspace";
import { useCommandRequests } from "./commandRequests";
import { usePageRequest } from "../../usePageRequest";
const props = defineProps<{
  base: string;
  tenant: string;
  accessEnabled: boolean;
  fleetEnabled: boolean;
  id: string;
  grant: Grant;
  api: Request;
  refreshKey: number;
}>();
const emit = defineEmits<{ navigate: [section: string, id: string]; commandCleanupFailed: [id: string] }>();
type Sample = { backfill?: boolean; msgId: string; type: string; ts: number; payload: unknown };
type Health = { online: boolean; lastSeenAt: string };
const devices = ref<Device[]>([]),
  device = ref<Device>(),
  health = ref<Health>();
const telemetry = ref<Sample[]>([]),
  commands = ref<CommandRecord[]>([]),
  next = ref("");
const lookup = ref(""),
  tab = ref<"commands" | "telemetry">("telemetry");
const profile = ref<AccessProfile>();
const boundModel = ref<Model>();
const lifecycle = ref<string>();
const registering = ref(false),
  editing = ref(false),
  payload = ref("{}"),
  ttlSeconds = ref(300);
const { pending, prepare, finish, forget } = useCommandRequests(props.tenant, props.id);
const { busy, error, run, guard } = usePageRequest();
const { busy: loadingStatus, error: statusError, run: readStatus } = usePageRequest();
function loadStatus() {
  if (!props.id) return;
  const endpoint = props.base + "/devices/" + encodeURIComponent(props.id);
  return readStatus(async (current, signal) => {
    const [d, h] = await Promise.all([
      props.api<Device>(endpoint, { signal }),
      props.api<Health>(endpoint + "/status", { signal }),
    ]);
    if (!current()) return;
    device.value = d;
    health.value = h;
  });
}
const { busy: sending, error: sendError, run: submit } = usePageRequest();
const { busy: loadingAccess, error: accessError, run: readAccess } = usePageRequest();
defineExpose({
  refreshDisabled: computed(
    () => busy.value || loadingStatus.value || sending.value || registering.value,
  ),
});
function load(mode: "refresh" | "tab" | "more" = "refresh") {
  const more = mode === "more";
  return run(async (current, signal) => {
    if (!more) {
      next.value = "";
      devices.value = [];
      commands.value = [];
      telemetry.value = [];
    }
    const params = new URLSearchParams({ pageSize: "25" });
    if (more) params.set("cursor", next.value);
    const base = props.base + "/devices";
    if (!props.id) {
      const page = await props.api<Page<Device>>(base + "?" + params, { signal });
      if (current()) {
        devices.value.push(...page.items);
        next.value = page.nextCursor || "";
      }
      return;
    }
    const endpoint = base + "/" + encodeURIComponent(props.id);
    if (tab.value === "telemetry") {
      const page = await props.api<Page<Sample>>(
        endpoint + "/telemetry?" + params,
        { lossless: true, signal },
      );
      if (current()) {
        telemetry.value.push(...page.items);
        next.value = page.nextCursor || "";
      }
    } else {
      const page = await props.api<Page<CommandRecord>>(
        endpoint + "/commands?" + params,
        { signal },
      );
      if (current()) {
        commands.value.push(...page.items);
        next.value = page.nextCursor || "";
      }
    }
  });
}
async function registerDevice(input: {
  deviceId: string;
  productId: string;
  secret: string;
}) {
  const current = guard();
  const created = await props.api<Device>(
    props.base + "/devices",
    "POST",
    input,
  );
  if (current()) {
    registering.value = false;
    emit("navigate", "devices", created.deviceId);
  }
}
const { busy: loadingModel, error: modelError, run: readModel } = usePageRequest();
function loadBoundModel() {
  if (!props.fleetEnabled || !props.id) return;
  return readModel(async (current, signal) => {
    const fleet = props.base + "/fleet";
    const bound = await props.api<FleetDevice>(fleet + "/devices/" + encodeURIComponent(props.id), { signal });
    if (!current()) return;
    lifecycle.value = bound.lifecycle;
    const model = bound.modelVersion > 0
      ? await props.api<Model>(fleet + modelVersionPath(bound.productId, bound.modelVersion), { signal })
      : undefined;
    if (current()) boundModel.value = model && displayModel(model);
  });
}
watch(() => props.refreshKey, loadBoundModel, { immediate: true });
function accessProfile(update?: AccessProfile) {
  // An in-flight load or save already reads the current profile before it finishes.
  if (loadingAccess.value) return;
  const path = props.base + "/devices/" + encodeURIComponent(props.id) + "/access";
  return readAccess(async (current, signal) => {
    if (update) {
      await props.api(path, "PUT", update);
      if (!current()) return;
    }
    const result = await props.api<AccessProfile>(path, { signal });
    if (current()) profile.value = result;
  });
}
function switchTab(value: "commands" | "telemetry") {
  if (tab.value === value) return;
  tab.value = value;
  void load("tab");
}
async function send() {
  if (sending.value) return;
  return submit(async current => {
    const data = JSON.parse(payload.value);
    if (!data || Array.isArray(data) || typeof data !== "object")
      throw Error(tr('请输入 JSON 对象'));
    const target = props.base + "/devices/" + encodeURIComponent(props.id) + "/commands";
    // Parsing checks the outer shape only. The server must see every key and
    // the original numeric literals, including integers beyond JS precision.
    const body = `{"payload":${payload.value},"ttlSeconds":${JSON.stringify(ttlSeconds.value)}}`;
    const attempt = await prepare(body, current);
    if (!attempt) return;
    try {
      const c = await props.api<CommandRecord>(
        target,
        "POST",
        new Blob([body], { type: "application/json" }),
        attempt.key,
      );
      if (current()) openCommand(attempt.key, c.id);
    } catch (err) {
      if (current() && (err as { status?: number }).status === 400) finish(attempt.key, true);
      throw err;
    }
  });
}
function openCommand(key: string, id: string) {
  if (!id) throw Error(tr("命令结果尚未确认"));
  if (!finish(key)) emit("commandCleanupFailed", id);
  emit("navigate", "commands", id);
}
function clearCommand(key: string) {
  if (sending.value || !confirm(tr("已核对原操作结果？清除后再次提交可能创建新记录。"))) return;
  return submit(async () => forget(key));
}
function lookupCommand(key: string) {
  if (sending.value) return;
  return submit(async (current, signal) => {
    const path = props.base + "/devices/" + encodeURIComponent(props.id) + "/command-request";
    try {
      const c = await props.api<{ id: string }>(path, { signal }, undefined, key);
      if (current()) openCommand(key, c.id);
    } catch (err) {
      if ((err as { status?: number }).status === 404)
        throw Error(tr("暂未查到命令，请稍后再查或用原参数重试"));
      throw err;
    }
  });
}
watch(
  () => props.refreshKey,
  () => { void loadStatus(); void load(); },
  { immediate: true },
);
</script>
<template>
  <div class="heading">
    <h1>{{ id ? tr('设备详情') : tr('设备管理') }}</h1>
    <button
      v-if="!id && grant.registerDevices"
      class="primary"
      @click="registering = true"
    >
      <Plus />{{ tr('注册设备') }}
    </button>
    <button
      v-if="device && grant.write && lifecycle !== 'retired'"
      class="primary"
      @click="editing = !editing"
    >
      <CommandIcon />{{ tr('下发命令') }}
    </button>
  </div>
  <RegisterDevice
    v-if="registering"
    :save="registerDevice"
    @close="registering = false"
  />
  <p v-if="statusError" class="error" role="alert">{{ statusError }} <button @click="loadStatus">{{ tr('重试设备状态') }}</button></p>
  <p v-if="error" class="error" role="alert">{{ error }}</p>
  <form
    v-if="!id"
    class="lookup filterbar"
    @submit.prevent="emit('navigate', 'devices', lookup)"
  >
    <input
      v-model.trim="lookup"
      :placeholder="tr('输入完整设备 ID')"
      :aria-label="tr('设备 ID')"
      required
    /><button><Search />{{ tr('打开设备') }}</button>
  </form>
  <section v-if="device">
    <div class="deviceHead">
      <h2>{{ device.deviceId }}</h2>
      <span class="pill">{{ statusError ? tr('状态未知') : health?.online ? tr('在线') : tr('离线') }}</span>
    </div>
    <dl>
      <dt>{{ tr('产品 ID') }}</dt>
      <dd>{{ device.productId }}</dd>
      <dt>{{ tr('最近上报') }}</dt>
      <dd>{{ stamp(health?.lastSeenAt) }}</dd>
    </dl>
    <button v-if="fleetEnabled" @click="emit('navigate', 'fleet', device.deviceId)">{{ tr('测点历史与影子') }}</button>
    <p v-if="modelError" role="alert">{{ tr('读取设备物模型失败：') }}{{ modelError }} <button @click="loadBoundModel">{{ tr('重试') }}</button></p>
    <DeviceFirmware v-if="!modelError && boundModel?.supportsOta" :api="api" :tenant="tenant" :device="id" :refresh-key="refreshKey" />
    <details v-if="accessEnabled && (profile || (!loadingModel && !modelError))" @toggle="event => { if ((event.target as HTMLDetailsElement).open) accessProfile(); }">
      <summary>{{ tr('接入配置') }}</summary>
      <p v-if="accessError" role="alert">{{ accessError }}</p>
      <p v-if="lifecycle === 'retired'">{{ tr('设备已退役，接入配置只读。') }}</p>
      <DeviceAccess v-if="profile" :profile="profile" :metrics="boundModel?.metrics" :editable="canEditAccess(grant.registerDevices, lifecycle)" :busy="loadingAccess || loadingModel || !!modelError" @save="accessProfile" @reload="accessProfile()" />
    </details>
    <p v-if="sendError" class="error" role="alert">{{ sendError }}</p>
    <template v-if="grant.write && !sending">
      <p v-for="attempt in pending" :key="attempt.key" class="filterbar">
        {{ stamp(attempt.at) }} · {{ attempt.confirmed ? tr('提交已成功') : tr('命令结果尚未确认') }}
        <button @click="lookupCommand(attempt.key)">{{ tr('查询下发结果') }}</button>
        <button @click="clearCommand(attempt.key)">{{ tr('已核对，清除标识') }}</button>
      </p>
    </template>
    <form v-if="editing && lifecycle !== 'retired'" class="compose" @submit.prevent="send">
      <label
        >{{ tr('发给') }} {{ device.deviceId }} {{ tr('的命令载荷') }}<textarea
          v-model="payload"
          :disabled="sending"
          rows="4"
          required
        ></textarea></label
      >
      <label>{{ tr('下发有效期（秒）') }}<input v-model.number="ttlSeconds" :disabled="sending" type="number" min="1" max="86400" required /></label>
      <button class="primary" :disabled="sending || busy">{{ tr('确认下发') }}</button>
    </form>
    <div class="tabs">
      <button
        :aria-pressed="tab === 'telemetry'"
        @click="switchTab('telemetry')"
        :disabled="sending"
      >
        {{ tr('遥测记录') }}</button
      ><button
        :aria-pressed="tab === 'commands'"
        @click="switchTab('commands')"
        :disabled="sending"
      >
        {{ tr('设备命令') }}
      </button>
    </div>
  </section>
  <section v-if="!id || device" class="grid">
    <table v-if="!id">
      <thead>
        <tr>
          <th>{{ tr('设备 ID') }}</th>
          <th>{{ tr('产品 ID') }}</th>
          <th>{{ tr('注册时间') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="d in devices" :key="d.deviceId">
          <td>
            <RecordButton @click="emit('navigate', 'devices', d.deviceId)">
              {{ d.deviceId }}
            </RecordButton>
          </td>
          <td>{{ d.productId }}</td>
          <td>{{ stamp(d.createdAt) }}</td>
        </tr>
      </tbody>
    </table>
    <table v-else-if="id && tab === 'telemetry'">
      <thead>
        <tr>
          <th>{{ tr('上报时间') }}</th>
          <th>{{ tr('接入方式') }}</th>
          <th>{{ tr('类型') }}</th>
          <th>{{ tr('载荷') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="s in telemetry" :key="s.msgId">
          <td>{{ stamp(s.ts) }}</td>
          <td>{{ s.backfill ? tr('历史补传') : tr('实时上报') }}</td>
          <td>{{ s.type }}</td>
          <td>
            <code>{{ formatPayload(s.payload) }}</code>
          </td>
        </tr>
      </tbody>
    </table>
    <CommandTable
      v-else
      :rows="commands"
      @open="emit('navigate', 'commands', $event)"
    />
    <div
      v-if="
        !busy &&
        !error &&
        !devices.length &&
        !commands.length &&
        !telemetry.length
      "
      class="empty"
    >
      {{ tr('暂无记录') }}
    </div>
    <button v-if="next" :disabled="busy || sending" @click="load('more')">{{ tr('加载更多') }}</button>
  </section>
  <p v-if="busy" role="status">{{ tr('正在读取…') }}</p>
</template>
