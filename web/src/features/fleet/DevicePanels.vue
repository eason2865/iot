<script setup lang="ts">
import { can } from "../../permissions";
import { tr } from "../../i18n.ts";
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
const { metric, interval, appliedMetric, applyHistory, alarmFocus, history, historyError, loadingHistory, readHistory } =
  useDeviceHistory(props.request, path, props.deviceModel, props.alarm);
const {
  access,
  shadow,
  shadowConflict,
  awaitingShadow,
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
  <p v-if="loadingConfig" role="status">{{ tr('正在读取接入配置…') }}</p>
  <p v-if="configError" role="alert" class="error">
    {{ configError }}
    <button :disabled="busy || loadingConfig" @click="loadDeviceConfig()">{{ tr('重试接入配置') }}</button>
  </p>
  <div v-show="!configError">
    <p v-if="selected.lifecycle === 'retired'">{{ tr('设备已退役，接入配置只读。') }}</p>
    <DeviceAccess
      v-if="access"
      @reload="loadDeviceConfig()"
      :profile="access"
      :metrics="deviceModel?.metrics"
      :editable="
        canEditAccess(can(grant, 'device:access'), selected.lifecycle)
      "
      :busy="busy || loadingConfig"
      @save="(profile) => save(() => saveAccess(profile))"
    />
    <h3 v-if="shadow">{{ tr('设备影子') }}</h3>
    <p v-if="awaitingShadow" role="status">
      {{ tr('期望配置已保存，请重新读取设备影子') }}
      <button :disabled="busy || loadingConfig" @click="loadDeviceConfig">{{ tr('重新读取') }}</button>
    </p>
    <dl v-else-if="shadow">
      <dt>{{ tr('期望配置') }}</dt>
      <dd>
        v{{ shadow.version }} · {{ shadow.desired.reportIntervalSeconds ?? tr('未配置')
        }}{{ shadow.desired.reportIntervalSeconds ? tr(' 秒') : "" }}
      </dd>
      <dt>{{ tr('设备回报') }}</dt>
      <dd>
        v{{ shadow.reportedVersion }} · {{ shadow.reported.reportIntervalSeconds ?? tr('暂无')
        }}{{ shadow.reported.reportIntervalSeconds ? tr(' 秒') : "" }}
      </dd>
      <dt>{{ tr('同步状态') }}</dt>
      <dd>{{ shadow.inSync ? tr('已同步') : shadow.version ? tr('待同步') : tr('未配置') }}</dd>
    </dl>
    <form
      v-if="
        shadow &&
        can(grant, 'shadow:update') &&
        (!selected.lifecycle || selected.lifecycle === 'active') &&
        !selected.revoked
      "
      class="filterbar lookup"
      @submit.prevent="save(saveShadow)"
    >
      <label
        >{{ tr('上报周期（秒）') }}<input
          v-model.number="desiredSeconds"
          :disabled="busy || loadingConfig || awaitingShadow"
          type="number"
          min="1"
          max="3600"
          required
      /></label>
      <button :disabled="busy || loadingConfig || awaitingShadow">{{ tr('保存期望配置') }}</button>
      <button
        v-if="shadowConflict && !awaitingShadow"
        type="button"
        :disabled="busy || loadingConfig"
        @click="useLatestShadow"
      >
        {{ tr('使用最新期望配置') }}
      </button>
    </form>
  </div>

  <template v-if="deviceModel">
    <VehicleAssistant
      v-if="supportsVehicle"
      :api="api"
      :base="root + path + '/vehicle'"
      :metrics="deviceModel.metrics"
      :writable="can(grant, 'vehicle:ask')"
    />
    <h3><Activity aria-hidden="true" /> {{ tr('测点历史') }}</h3>
    <form
      class="filterbar lookup"
      @submit.prevent="applyHistory()"
    >
      <label
        >{{ tr('测点') }}<select v-model="metric">
          <option v-for="m in deviceModel.metrics" :key="m.key" :value="m.key">
            {{ m.label }}
          </option>
        </select></label
      >
      <label
        >{{ tr('范围') }}<select v-model.number="interval">
          <option :value="1">{{ tr('最近 1 小时') }}</option>
          <option :value="24">{{ tr('最近 24 小时') }}</option>
          <option :value="168">{{ tr('最近 7 天') }}</option>
        </select></label
      >
      <button :disabled="busy">{{ tr('查询') }}</button>
      <a
        v-if="history && can(grant, 'history:export')"
        class="button-link"
        :href="'/console/api' + root + history.url + '&format=csv'"
        ><Download />{{ tr('导出 CSV') }}</a
      >
    </form>
    <p v-if="loadingHistory" role="status">{{ tr('正在读取测点历史…') }}</p>
    <p v-if="historyError" role="alert" class="error">
      {{ tr('测点历史加载失败：') }}{{ historyError }}
      <button :disabled="busy" @click="readHistory()">{{ tr('重试历史查询') }}</button>
    </p>
    <p v-if="history" class="muted">
      {{ deviceModel.metrics.find(m => m.key === history?.metric.key)?.label ?? history.metric.label }} · {{ history.metric.unit
      }}<span v-if="alarmFocus !== undefined"> {{ tr('· 告警前后 15 分钟') }}</span>
    </p>
    <MeasurementHistory
      v-if="history"
      :points="history.points"
      :bucket-ms="history.bucketMs"
      :from="history.from"
      :to="history.to"
      :unit="history.metric.unit"
    />
    <InsightPanel
      v-for="m in deviceModel.metrics.filter((field) => field.key === appliedMetric)"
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
