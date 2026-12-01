<script setup lang="ts">
import { ref, watch } from "vue";
import ServiceMonitor from "./ServiceMonitor.vue";
import ScenarioDiagrams from "./ScenarioDiagrams.vue";
import AlertSessions, { type AlertRecord } from "./AlertSessions.vue";
import { usePageRequest } from "../../usePageRequest";
import type { Request } from "../../request";
import type { Monitoring, Page } from "../../workspace";
const props = defineProps<{
  monitoring: boolean;
  grafanaURL?: string;
  api: Request;
  refreshKey: number;
}>();
const targets = ref<Monitoring>(),
  alerts = ref<AlertRecord[]>([]);
const { busy, error, run } = usePageRequest();
defineExpose({ refreshDisabled: busy });
watch(
  () => props.refreshKey,
  () =>
    run(async (current) => {
      if (props.monitoring) {
        targets.value = undefined;
        const result = await props.api<Monitoring>("/monitoring");
        if (current()) targets.value = result;
      } else {
        const page = await props.api<Page<AlertRecord>>("/alerts");
        if (current()) alerts.value = page.items;
      }
    }),
  { immediate: true },
);
</script>
<template>
  <p v-if="error" class="error" role="alert">{{ error }}</p>
  <template v-if="monitoring">
    <ServiceMonitor v-if="targets" :data="targets" :grafanaURL="grafanaURL" />
    <ScenarioDiagrams />
  </template>
  <AlertSessions
    v-else-if="!busy && !error"
    :alerts="alerts"
    :answer="
      (id, messages) =>
        api('/alerts/' + encodeURIComponent(id) + '/messages', 'POST', {
          messages,
        })
    "
  />
  <p v-if="busy" role="status">正在读取…</p>
</template>
