<script setup lang="ts">
import { ref, watch } from "vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../usePageRequest";
import { otaStates } from "./ota";

const props = defineProps<{ api: Request; tenant: string; device: string; refreshKey: number }>();
const expanded = ref(false);
type FirmwareState = {
  hardware: string;
  version: string;
  lastJob: string;
  status: string;
  targetVersion: string;
};
const state = ref<FirmwareState>();
const { run, error, busy } = usePageRequest();
function load() {
  return run(async (current, signal) => {
    const endpoint = "/tenants/" + encodeURIComponent(props.tenant) + "/fleet/devices/" + encodeURIComponent(props.device) + "/firmware";
    const result = await props.api<FirmwareState>(endpoint, { signal });
    if (current()) state.value = result;
  });
}
watch([expanded, () => props.refreshKey], () => { if (expanded.value) void load(); });
</script>

<template>
  <details @toggle="expanded = ($event.target as HTMLDetailsElement).open">
    <summary>固件状态</summary>
    <p v-if="busy" role="status">正在读取固件状态…</p>
    <p v-else-if="error" role="alert">{{ error }} <button @click="load">重试</button></p>
    <template v-else-if="state">
      <p>{{ state.version ? state.hardware + ' · 当前运行版本 ' + state.version : '尚未收到设备上报的固件版本' }}</p>
      <p v-if="state.lastJob">
        最近任务 · 目标版本 {{ state.targetVersion }} · {{ otaStates[state.status] || state.status }}
        <a class="button-link" :href="'#/' + encodeURIComponent(tenant) + '/fleet/ota/jobs/' + encodeURIComponent(state.lastJob)">查看发布任务</a>
      </p>
    </template>
  </details>
</template>
