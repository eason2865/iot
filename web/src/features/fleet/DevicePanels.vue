<script setup lang="ts">
import { computed, watch } from "vue";
import { Activity, Download } from "@lucide/vue";
import { canEditAccess } from "../devices/accessProfile";
import DeviceAccess from "../devices/DeviceAccess.vue";
import VehicleAssistant from "./VehicleAssistant.vue";
import InsightPanel from "./InsightPanel.vue";
import MeasurementHistory from "./MeasurementHistory.vue";
import type { Alarm, Device, Model } from "./types";
import type { Grant } from "../../workspace";
import type { Request } from "../../request";
import { devicePath } from "./useDeviceSelection";
import { useDeviceHistory } from "./useDeviceHistory";
import { useDeviceShadow } from "./useDeviceShadow";

const props = defineProps<{
  selected: Device;
  refreshKey: number;
  deviceModel?: Model;
  alarm?: Alarm;
  tenant: string;
  root: string;
  grant: Grant;
  api: Request;
  request: Request;
  busy: boolean;
  run: (work: () => Promise<void>) => Promise<void>;
}>();
const emit = defineEmits<{ message: [string] }>();
// A new selection mounts a fresh panel. Refresh keeps the same instance and drafts.
const path = devicePath(props.selected.deviceId);
const supportsVehicle = computed(
  () =>
    props.deviceModel?.metrics.some((m) => m.key === "speedKmh" && m.unit === "km/h") &&
    props.deviceModel.metrics.some((m) => m.key === "odometerKm" && m.unit === "km"),
);
const { metric, interval, alarmFocus, history, historyError, loadingHistory, readHistory } =
  useDeviceHistory(props.request, path, props.deviceModel, props.alarm);
const {
  access,
  shadow,
  shadowBase,
  desiredSeconds,
  loadingConfig,
  configError,
  loadDeviceConfig,
  saveAccess,
  saveShadow,
  useLatestShadow,
} = useDeviceShadow(props.api, props.request, props.tenant, path);

function save(work: () => Promise<string>) {
  return props.run(async () => emit("message", await work()));
}
watch(
  () => props.selected,
  () => {
    void loadDeviceConfig();
    void readHistory();
  },
  { immediate: true },
);
</script>

<template>
  <p v-if="loadingConfig" role="status">正在读取接入配置…</p>
  <p v-if="configError" role="alert" class="error">
    接入配置加载失败：{{ configError }}
    <button :disabled="busy || loadingConfig" @click="loadDeviceConfig()">重试接入配置</button>
  </p>
  <div v-show="!configError">
    <p v-if="selected.lifecycle === 'retired'">设备已退役，接入配置只读。</p>
    <DeviceAccess
      v-if="access"
      @reload="loadDeviceConfig()"
      :profile="access"
      :metrics="deviceModel?.metrics"
      :editable="
        canEditAccess(grant.registerDevices, selected.lifecycle)
      "
      :busy="busy || loadingConfig"
      @save="(profile) => save(() => saveAccess(profile))"
    />
    <h3 v-if="shadow">设备影子</h3>
    <dl v-if="shadow">
      <dt>期望配置</dt>
      <dd>
        v{{ shadow.version }} · {{ shadow.desired.reportIntervalSeconds ?? "未配置"
        }}{{ shadow.desired.reportIntervalSeconds ? " 秒" : "" }}
      </dd>
      <dt>设备回报</dt>
      <dd>
        v{{ shadow.reportedVersion }} · {{ shadow.reported.reportIntervalSeconds ?? "暂无"
        }}{{ shadow.reported.reportIntervalSeconds ? " 秒" : "" }}
      </dd>
      <dt>同步状态</dt>
      <dd>{{ shadow.inSync ? "已同步" : shadow.version ? "待同步" : "未配置" }}</dd>
    </dl>
    <form
      v-if="
        shadow &&
        grant.write &&
        (!selected.lifecycle || selected.lifecycle === 'active') &&
        !selected.revoked
      "
      class="filterbar lookup"
      @submit.prevent="save(saveShadow)"
    >
      <label
        >上报周期（秒）<input
          v-model.number="desiredSeconds"
          :disabled="busy || loadingConfig"
          type="number"
          min="1"
          max="3600"
          required
      /></label>
      <button :disabled="busy || loadingConfig">保存期望配置</button>
      <button
        v-if="shadowBase && shadowBase.version !== shadow.version"
        type="button"
        :disabled="busy || loadingConfig"
        @click="useLatestShadow"
      >
        使用最新期望配置
      </button>
    </form>
  </div>

  <template v-if="deviceModel">
    <VehicleAssistant
      v-if="supportsVehicle"
      :api="api"
      :base="root + path + '/vehicle'"
      :metrics="deviceModel.metrics"
      :writable="!!grant.write"
    />
    <h3><Activity aria-hidden="true" /> 测点历史</h3>
    <form
      class="filterbar lookup"
      @submit.prevent="
        alarmFocus = undefined;
        readHistory();
      "
    >
      <label
        >测点<select v-model="metric">
          <option v-for="m in deviceModel.metrics" :key="m.key" :value="m.key">
            {{ m.label }}
          </option>
        </select></label
      >
      <label
        >范围<select v-model.number="interval">
          <option :value="1">最近 1 小时</option>
          <option :value="24">最近 24 小时</option>
          <option :value="168">最近 7 天</option>
        </select></label
      >
      <button :disabled="busy">查询</button>
      <a
        v-if="history"
        class="button-link"
        :href="'/console/api' + root + history.url + '&format=csv'"
        ><Download />导出 CSV</a
      >
    </form>
    <p v-if="loadingHistory" role="status">正在读取测点历史…</p>
    <p v-if="historyError" role="alert" class="error">
      测点历史加载失败：{{ historyError }}
      <button :disabled="busy" @click="readHistory()">重试历史查询</button>
    </p>
    <p v-if="history" class="muted">
      {{ history.metric.label }} · {{ history.metric.unit
      }}<span v-if="alarmFocus !== undefined"> · 告警前后 15 分钟</span>
    </p>
    <MeasurementHistory
      v-if="history"
      :points="history.points"
      :from="history.from"
      :to="history.to"
      :unit="history.metric.unit"
    />
    <InsightPanel
      v-for="m in deviceModel.metrics.filter((field) => field.key === metric)"
      :key="path + '/' + m.key"
      :refresh-key="refreshKey"
      :base="root + path + '/insights/' + encodeURIComponent(m.key)"
      :api="api"
      :metric="m"
      :grant="grant"
    />
  </template>
</template>
<style scoped>
h3 svg {
  vertical-align: middle;
  width: 17px;
}
</style>
