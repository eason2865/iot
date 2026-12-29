<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { tr } from "../../i18n.ts";
import { stamp } from "../../workspace";
import type { Device } from "./types";

defineProps<{
  devices: Device[];
  hasNext: boolean;
  busy: boolean;
  modelLabel: (id: string, version?: number) => string;
}>();
const emit = defineEmits<{ select: [device: Device]; more: [] }>();
const labels: Record<string, string> = { active: tr('启用'), disabled: tr('停用'), retired: tr('退役') };
</script>
<template>
  <section class="grid">
    <RecordTable v-if="devices.length">
      <thead>
        <tr>
          <th>{{ tr('设备') }}</th>
          <th>{{ tr('产品') }}</th>
          <th>{{ tr('站点') }}</th>
          <th>{{ tr('状态') }}</th>
          <th>{{ tr('最近上报') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="d in devices" :key="d.deviceId">
          <td>
            <button class="record-button" :disabled="busy" @click="emit('select', d)">
              {{ d.deviceId }}
            </button>
          </td>
          <td>
            {{ modelLabel(d.productId, d.modelVersion)
            }}<span v-if="d.modelVersion"> · v{{ d.modelVersion }}</span>
          </td>
          <td>{{ d.siteId || "—" }}</td>
          <td>{{ labels[d.lifecycle] }}{{ d.revoked ? tr(' · 凭据已吊销') : "" }}</td>
          <td>{{ stamp(d.lastSeenAt) }}</td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-else class="empty">{{ tr('暂无匹配的设备') }}</p>
    <button v-if="hasNext" :disabled="busy" @click="emit('more')">
      {{ tr('加载更多') }}
    </button>
  </section>
</template>
