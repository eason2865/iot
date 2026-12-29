<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { ref, watch } from "vue";
import { Clock3 } from "@lucide/vue";
import OverviewPanel from "./OverviewPanel.vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../composables/usePageRequest";
import {
  messageOf,
  type Overview,
  type Page,
  type CommandRecord,
  type Monitoring,
} from "../../workspace";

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
const summary = ref<Overview>(),
  commands = ref<CommandRecord[]>([]),
  monitor = ref<Monitoring>(),
  refreshed = ref<Date>();
const commandsError = ref(""),
  monitorError = ref("");
const { busy, error, run } = usePageRequest();
defineExpose({ refreshDisabled: busy });
watch(
  () => props.refreshKey,
  () =>
    run(async (current, signal) => {
      summary.value = undefined;
      const [overview, recent, targets] = await Promise.allSettled([
        props.api<Overview>(props.base + "/overview", { signal }),
        props.showCommands ? props.api<Page<CommandRecord>>(props.base + "/commands?pageSize=5", { signal }) : Promise.resolve({items: []}),
        props.platform
          ? props.api<Monitoring>("/monitoring", { signal })
          : Promise.resolve(undefined),
      ]);
      if (!current()) return;
      if (overview.status === "rejected") throw overview.reason;
      summary.value = overview.value;
      commands.value = recent.status === "fulfilled" ? recent.value.items : [];
      commandsError.value =
        recent.status === "rejected" ? messageOf(recent.reason) : "";
      monitor.value =
        targets.status === "fulfilled" ? targets.value : undefined;
      monitorError.value =
        targets.status === "rejected" ? messageOf(targets.reason) : "";
      refreshed.value = new Date();
    }),
  { immediate: true },
);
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
  <OverviewPanel
    v-if="summary"
    :summary="summary"
    :commands="commands"
    :show-commands="showCommands"
    :show-devices="showDevices"
    :commands-error="commandsError"
    :platform="platform"
    :monitor="monitor"
    :monitor-error="monitorError"
    @navigate="(s, id) => emit('navigate', s, id)"
  />
  <p v-if="busy" role="status">{{ tr('正在读取…') }}</p>
</template>
