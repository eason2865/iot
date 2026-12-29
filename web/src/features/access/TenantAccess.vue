<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { tr } from "../../i18n.ts";
import { ArrowRight, Layers3 } from "@lucide/vue";
import { businessWriteLabel, deviceManagementLabel } from "../../access";
import type { Grant } from "../../workspace";
defineProps<{ tenants: Record<string, Grant> }>();
const emit = defineEmits<{ select: [tenant: string] }>();
</script>
<template>
  <section class="grid">
    <div class="panel-heading padded">
      <div class="panel-title">
        <Layers3 />
        <h2>{{ tr('已授权租户') }}</h2>
      </div>
      <span class="muted">{{ Object.keys(tenants).length }} {{ tr('个租户') }}</span>
    </div>
    <RecordTable>
      <thead>
        <tr>
          <th>{{ tr('租户') }}</th>
          <th>{{ tr('账号权限') }}</th>
          <th>{{ tr('工作空间') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="(g, t) in tenants" :key="t">
          <td>{{ t }}</td>
          <td>
            <div class="grant-list">
              <span>{{ tr('查看') }}</span><span v-if="g.write">{{ businessWriteLabel }}</span
              ><span v-if="g.registerDevices">{{ deviceManagementLabel }}</span
              ><span v-if="g.diagnose">{{ tr('命令诊断') }}</span>
            </div>
          </td>
          <td>
            <button class="row-action" @click="emit('select', t)">
              {{ tr('进入工作台') }} <ArrowRight aria-hidden="true" />
            </button>
          </td>
        </tr>
      </tbody>
    </RecordTable>
  </section>
</template>
