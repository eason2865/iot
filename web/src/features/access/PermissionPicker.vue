<script setup lang="ts">
import { computed } from "vue";
import { tr } from "../../i18n";
import { groups, dependencies, label, type Permission } from "../../permissions";

const selected = defineModel<Permission[]>({ required: true });
const props = defineProps<{ inherited?: Permission[]; diagnosable?: boolean }>();
const implied = computed(() => {
  const viaRole = props.inherited ?? [];
  return new Set([...viaRole, ...[...viaRole, ...selected.value].flatMap(dependencies)]);
});
const sections: Record<string,string> = {
  read: tr("菜单与查看"), manage: tr("设备与物模型"), write: tr("业务操作"),
  diagnose: tr("诊断分析"), ota: tr("OTA 固件升级"),
};
</script>

<template>
  <div class="permission-picker">
    <p class="muted">{{ tr('操作自动包含所需的查看权限。灰色勾选项来自角色或关联操作。') }}</p>
    <div v-for="{ group, actions } in groups" :key="group" class="permission-group" role="group" :aria-label="sections[group]">
      <h4>{{ sections[group] }}</h4>
      <div class="options">
        <label v-for="id in actions" :key="id" :title="id">
          <input v-if="implied.has(id) && !selected.includes(id)" type="checkbox" checked disabled />
          <input v-else type="checkbox" v-model="selected" :value="id"
            :disabled="group === 'diagnose' && diagnosable === false && !selected.includes(id)" />
          {{ label(id) }}
        </label>
      </div>
    </div>
  </div>
</template>

<style scoped>
.permission-picker { font-size: 13px; }
.permission-group { padding: 12px 0 7px; border-top: 1px solid var(--border); }
h4 { margin: 0 0 5px; color: var(--muted); font-size: 12px; }
.options { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(170px, 100%),1fr)); gap: 3px 12px; }
.options label { display: flex; align-items: center; gap: 6px; min-height: 32px; cursor: pointer; }
.options input { flex: none; }
@media (pointer: coarse) { .options label { min-height: 44px; } }
</style>
