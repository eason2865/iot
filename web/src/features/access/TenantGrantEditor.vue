<script setup lang="ts">
import { computed } from "vue";
import { businessWriteLabel, deviceManagementLabel } from "../../access";
import { tr } from "../../i18n";
import { label, type Permission, type TenantRole } from "../../permissions";
import type { Grant } from "../../workspace";
import PermissionPicker from "./PermissionPicker.vue";

const grant = defineModel<Grant>({ required: true });
const props = defineProps<{ roles: TenantRole[]; diagnosable: boolean; alertsAvailable: boolean }>();
const unavailable = computed(() => {
  const ids = new Set<Permission>();
  if (!props.diagnosable) ids.add("command:diagnose");
  if (!props.alertsAvailable) ids.add("alarm:analyze");
  return ids;
});
const custom = computed(() => !!(grant.value.permissions || grant.value.roles));
const inherited = computed(() => props.roles.filter(r => grant.value.roles?.includes(r.name)).flatMap(r => r.permissions));
let otherDraft: Grant | undefined;
function selectMode(fine: boolean) {
  if (custom.value === fine) return;
  const previous = grant.value;
  grant.value = otherDraft ?? { write: false, diagnose: false, ...(fine ? { permissions: [], roles: [] } : {}) };
  otherDraft = previous;
}
</script>

<template>
  <div class="grant-editor">
    <div class="modes">
      <button type="button" :aria-pressed="!custom" @click="selectMode(false)">{{ tr('快捷授权') }}</button>
      <button type="button" :aria-pressed="custom" @click="selectMode(true)">{{ tr('精细授权') }}</button>
    </div>
    <div v-if="!custom" class="checks">
      <span>{{ tr('可查看本租户全部业务页面并导出历史数据') }}</span>
      <label><input type="checkbox" v-model="grant.registerDevices" />{{ deviceManagementLabel }}</label>
      <label><input type="checkbox" v-model="grant.write" />{{ businessWriteLabel }}</label>
      <label><input type="checkbox" :disabled="unavailable.size > 0 && !grant.diagnose" v-model="grant.diagnose" />{{ tr('诊断分析') }}</label>
      <small v-if="unavailable.size === 1" class="muted">{{ tr('请在精细授权中选择可用的诊断权限。') }}</small>
    </div>
    <template v-else>
      <div v-if="roles.length" class="checks">
        <label v-for="role in roles" :key="role.name" :title="role.permissions.map(label).join(' · ')">
          <input type="checkbox" v-model="grant.roles" :value="role.name"
            :disabled="!grant.roles?.includes(role.name) && role.permissions.some(p => unavailable.has(p))" />
          {{ role.name }}
        </label>
      </div>
      <PermissionPicker v-model="grant.permissions!" :inherited="inherited" :unavailable="unavailable" />
    </template>
  </div>
</template>

<style scoped>
.grant-editor { padding: 8px 0 8px 12px; border-left: 2px solid var(--border); margin: 6px 0 6px 5px; }
.grant-editor .checks { margin: 8px 0; overflow-wrap: anywhere; }
.modes { display: flex; flex-wrap: wrap; gap: 5px; margin-bottom: 10px; }
.modes button[aria-pressed=true] { color: var(--accent); background: var(--accent-wash); border-color: var(--accent); }
</style>
