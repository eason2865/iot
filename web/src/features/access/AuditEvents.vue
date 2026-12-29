<script setup lang="ts">
import RecordTable from "../../RecordTable.vue";
import { label, type Permission } from "../../permissions";
import { stamp } from "../../workspace";
import { tr } from "../../i18n.ts";
import { ref, watch } from "vue";
import {
  actions,
  type Access,
} from "../../access";
import type { Request } from "../../request";
import AccessChangePopover from "./AccessChangePopover.vue";
const props = defineProps<{ api: Request; refreshKey: number }>();
type Event = {
  id: string;
  at: string;
  actor: string;
  action: string;
  tenant: string;
  target: string;
  command: string;
  status: number | null;
  changes?: { roleBefore?: Permission[]; roleAfter?: Permission[]; before: Access | null; after: Access; keyChanged: boolean };
};
const empty = () => ({
  actor: "",
  tenant: "",
  target: "",
  action: "",
  outcome: "",
});
const form = ref(empty()),
  applied = ref(empty()),
  events = ref<Event[]>([]),
  cursor = ref(""),
  error = ref(""),
  busy = ref(false);
let epoch = 0;
async function load(more = false) {
  const n = ++epoch;
  busy.value = true;
  error.value = "";
  if (!more) {
    events.value = [];
    cursor.value = "";
  }
  const q = new URLSearchParams();
  for (const [key, v] of Object.entries(applied.value))
    if (v.trim()) q.set(key, v.trim());
  if (more) q.set("cursor", cursor.value);
  try {
    const p = await props.api<{ items: Event[]; nextCursor: string }>(
      "/audit-events?" + q.toString(),
    );
    if (n !== epoch) return;
    events.value = more ? [...events.value, ...p.items] : p.items;
    cursor.value = p.nextCursor;
  } catch (e) {
    if (n === epoch) error.value = (e as Error).message;
  } finally {
    if (n === epoch) busy.value = false;
  }
}
function search() {
  applied.value = { ...form.value };
  return load();
}
watch(() => props.refreshKey, () => load(), { immediate: true });
defineExpose({ refreshDisabled: busy });
</script>
<template>
  <form class="filterbar lookup" @submit.prevent="search()">
    <label>{{ tr('操作人') }}<input v-model="form.actor" :placeholder="tr('完整账号')" /></label
    ><label>{{ tr('租户') }}<input v-model="form.tenant" :placeholder="tr('租户 ID')" /></label
    ><label
      >{{ tr('操作对象') }}<input v-model="form.target" :placeholder="tr('设备、账号或命令 ID')"
    /></label>
    <label
      >{{ tr('操作') }}<select v-model="form.action" :aria-label="tr('操作')">
        <option value="">{{ tr('全部操作') }}</option>
        <option v-for="(label, key) in actions" :key="key" :value="key">
          {{ label }}
        </option>
      </select></label
    >
    <label
      >{{ tr('结果') }}<select v-model="form.outcome">
        <option value="">{{ tr('全部结果') }}</option>
        <option value="success">{{ tr('成功') }}</option>
        <option value="failed">{{ tr('失败') }}</option>
        <option value="unknown">{{ tr('待确认') }}</option>
      </select></label
    >
    <button class="primary">{{ tr('查询') }}</button
    ><button
      type="button"
      @click="
        form = empty();
        search();
      "
    >
      {{ tr('清空') }}
    </button>
  </form>
  <p v-if="error" role="alert">{{ error }}</p>
  <section class="grid">
    <RecordTable>
      <thead>
        <tr>
          <th>{{ tr('时间') }}</th>
          <th>{{ tr('操作人') }}</th>
          <th>{{ tr('操作') }}</th>
          <th>{{ tr('租户') }}</th>
          <th>{{ tr('对象 / 命令 ID') }}</th>
          <th>{{ tr('结果') }}</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="e in events" :key="e.id">
          <td>
            {{ stamp(e.at) }}
          </td>
          <td>{{ e.actor }}</td>
          <td>
            {{ actions[e.action] || e.action }}
            <details v-if="e.changes && e.action.startsWith('role.')">
              <summary>{{ tr('权限变化') }}</summary>
              <p>{{ tr('变更前') }} · {{ e.changes.roleBefore?.map(label).join(' / ') || "—" }}</p>
              <p>{{ tr('变更后') }} · {{ e.changes.roleAfter?.map(label).join(' / ') || "—" }}</p>
            </details>
            <AccessChangePopover v-else-if="e.changes" :changes="e.changes" />
          </td>
          <td>{{ e.tenant || "—" }}</td>
          <td>
            {{ e.target }}
            <div v-if="e.command">{{ e.command }}</div>
          </td>
          <td>
            <span
              class="pill"
              :data-state="!e.status ? '' : e.status < 300 ? 'acked' : 'failed'"
              >{{ !e.status ? tr('待确认') : e.status < 300 ? tr('成功') : tr('失败') }}
              {{ e.status || "" }}</span
            >
          </td>
        </tr>
      </tbody>
    </RecordTable>
    <p v-if="busy" class="empty">{{ tr('正在读取审计记录…') }}</p>
    <p v-else-if="!events.length && !error" class="empty">{{ tr('暂无匹配的操作记录') }}</p>
    <button v-if="cursor" :disabled="busy" @click="load(true)">{{ tr('加载更多') }}</button>
  </section>
</template>
