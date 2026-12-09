<script setup lang="ts">
import { ref, watch } from "vue";
import {
  actions,
  type Access,
} from "../../access";
import type { Request } from "../../request";
import AccessChangePopover from "./AccessChangePopover.vue";
const props = defineProps<{ api: Request; refreshKey: number }>();
type Event = {
  id: number;
  at: string;
  actor: string;
  action: string;
  tenant: string;
  target: string;
  command: string;
  status: number | null;
  changes?: { before: Access | null; after: Access; keyChanged: boolean };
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
    <label>操作人<input v-model="form.actor" placeholder="完整账号" /></label
    ><label>租户<input v-model="form.tenant" placeholder="租户 ID" /></label
    ><label
      >操作对象<input v-model="form.target" placeholder="设备、账号或命令 ID"
    /></label>
    <label
      >操作<select v-model="form.action" aria-label="操作">
        <option value="">全部操作</option>
        <option v-for="(label, key) in actions" :key="key" :value="key">
          {{ label }}
        </option>
      </select></label
    >
    <label
      >结果<select v-model="form.outcome">
        <option value="">全部结果</option>
        <option value="success">成功</option>
        <option value="failed">失败</option>
        <option value="unknown">待确认</option>
      </select></label
    >
    <button class="primary">查询</button
    ><button
      type="button"
      @click="
        form = empty();
        search();
      "
    >
      清空
    </button>
  </form>
  <p v-if="error" role="alert">{{ error }}</p>
  <section class="grid">
    <table>
      <thead>
        <tr>
          <th>时间</th>
          <th>操作人</th>
          <th>操作</th>
          <th>租户</th>
          <th>对象 / 命令 ID</th>
          <th>结果</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="e in events" :key="e.id">
          <td>
            {{ new Date(e.at).toLocaleString("zh-CN", { hour12: false }) }}
          </td>
          <td>{{ e.actor }}</td>
          <td>
            {{ actions[e.action] || e.action }}
            <AccessChangePopover v-if="e.changes" :changes="e.changes" />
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
              >{{ !e.status ? "待确认" : e.status < 300 ? "成功" : "失败" }}
              {{ e.status || "" }}</span
            >
          </td>
        </tr>
      </tbody>
    </table>
    <p v-if="busy" class="empty">正在读取审计记录…</p>
    <p v-else-if="!events.length && !error" class="empty">暂无匹配的操作记录</p>
    <button v-if="cursor" :disabled="busy" @click="load(true)">加载更多</button>
  </section>
</template>
