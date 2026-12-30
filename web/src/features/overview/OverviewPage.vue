<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { shallowRef, watch } from "vue";
import { Clock3 } from "@lucide/vue";
import OverviewPanel from "./OverviewPanel.vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../composables/usePageRequest";
import type { Overview, Page, CommandRecord, Monitoring } from "../../workspace";

const props = defineProps<{
  base: string;
  tenant: string;
  platform: boolean;
  showCommands: boolean;
  showDevices: boolean;
  api: Request;
  refreshKey: number;
}>();
const emit = defineEmits<{ navigate: [section: string, id?: string] }>();
// Each panel refreshes independently. App keys the page by account and
// tenant, so only an unchanged resource can keep its data during a refresh.
function usePanel<T>(path: () => string | undefined) {
  const data = shallowRef<T>();
  const { busy, error, run } = usePageRequest();
  watch([path, () => props.refreshKey], ([url], [previous]) => {
    if (url !== previous) data.value = undefined;
    void run(async (current, signal) => {
      if (!url) return;
      const next = await props.api<T>(url, { signal });
      if (current()) data.value = next;
    });
  }, { immediate: true });
  return { data, busy, error };
}

const { data: summary, busy, error } = usePanel<Overview>(() => props.base + "/overview");
const { data: recent, error: commandsError } = usePanel<Page<CommandRecord>>(
  () => props.showCommands ? props.base + "/commands?pageSize=5" : undefined,
);
const { data: monitor, error: monitorError } = usePanel<Monitoring>(
  () => props.platform ? "/monitoring" : undefined,
);
const refreshed = shallowRef<Date>();
watch(summary, value => { refreshed.value = value ? new Date() : undefined; });
defineExpose({ refreshDisabled: busy });
</script>
<template>
  <div class="heading overview-header">
    <div>
      <h1>{{ tr('工作台总览') }}</h1>
      <p class="subtitle">
        {{ tenant }} <span> / </span>
        {{
          refreshed
            ? refreshed.toLocaleDateString(locale, {
                year: "numeric",
                month: "long",
                day: "numeric",
              })
            : tr('当前租户')
        }}
      </p>
    </div>
    <span v-if="refreshed" class="window-time"
      ><Clock3 />{{ tr('更新于') }}
      {{ refreshed.toLocaleTimeString(locale, { hour12: false }) }}</span
    >
  </div>
  <p v-if="error" class="error" role="alert">{{ error }}</p>
  <p v-if="busy && !summary" role="status">{{ tr('正在读取…') }}</p>
  <OverviewPanel
    :summary="summary"
    :commands="recent?.items"
    :show-commands="showCommands"
    :show-devices="showDevices"
    :commands-error="commandsError"
    :platform="platform"
    :monitor="monitor"
    :monitor-error="monitorError"
    @navigate="(s, id) => emit('navigate', s, id)"
  />
</template>
