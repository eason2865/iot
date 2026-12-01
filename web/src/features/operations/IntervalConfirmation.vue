<script setup lang="ts">
import { onUnmounted, ref, watch } from "vue";
import type { Request } from "../../request";

export type IntervalPreview = {
  operationId: string;
  tenant: string;
  device: string;
  seconds: number;
  token: string;
  expires: number;
};
const props = defineProps<{ preview: IntervalPreview; alertId: string; api: Request }>();
const emit = defineEmits<{ outcome: [value: string] }>();
const state = ref<"preview" | "cancelled" | "accepted">("preview");
const busy = ref(false);
const message = ref("");
watch(message, value => emit("outcome", value));
let version: number | undefined;
let timer: ReturnType<typeof setTimeout>;
let active = true;
onUnmounted(() => { active = false; clearTimeout(timer); });

async function refresh(polls = 0) {
  clearTimeout(timer);
  const p = props.preview;
  try {
    const shadow = await props.api<{
      version: number; inSync: boolean; desired: { reportIntervalSeconds?: number };
    }>(`/tenants/${encodeURIComponent(p.tenant)}/fleet/devices/${encodeURIComponent(p.device)}/shadow`);
    if (!active) return;
    if (shadow.version !== version || shadow.desired.reportIntervalSeconds !== p.seconds) {
      message.value = "期望配置已变更，请重新查询设备。";
    } else if (shadow.inSync) {
      message.value = `设备已上报并同步为 ${p.seconds} 秒。`;
    } else {
      message.value = "平台已保存，等待设备上报。";
      if (polls > 0) timer = setTimeout(() => void refresh(polls - 1), 5000);
    }
  } catch (e) {
    if (active) message.value = e instanceof Error ? e.message : "无法读取同步状态";
  }
}
async function confirm() {
  if (busy.value || state.value !== "preview") return;
  const p = props.preview;
  if (Date.now() >= p.expires * 1000) {
    state.value = "cancelled";
    message.value = "确认已过期，请重新提出修改。";
    return;
  }
  busy.value = true;
  try {
    const result = await props.api<{ version: number }>(
      `/tenants/${encodeURIComponent(p.tenant)}/alerts/${encodeURIComponent(props.alertId)}/confirmations`,
      "POST", { token: p.token },
    );
    if (!active) return;
    version = result.version;
    state.value = "accepted";
    message.value = "平台已保存，正在核对设备上报。";
    await refresh(12);
  } catch (e) {
    message.value = e instanceof Error ? e.message : "确认失败，请查询当前采样周期";
  } finally { busy.value = false; }
}
</script>

<template>
  <section class="interval-action" :aria-label="'采样周期修改 ' + preview.device">
    <strong>修改采样周期 · {{ preview.seconds }} 秒</strong>
    <div>{{ preview.tenant }} / {{ preview.device }}</div>
    <div v-if="state === 'preview'" class="actions">
      <button type="button" class="primary" :disabled="busy" @click="confirm">确认执行</button>
      <button type="button" :disabled="busy" @click="state = 'cancelled'; message = '已取消'">取消</button>
    </div>
    <div v-if="message" role="status">{{ message }}</div>
    <button v-if="state === 'accepted'" type="button" @click="refresh()">刷新同步状态</button>
  </section>
</template>

<style scoped>
.interval-action { display: grid; gap: 8px; padding: 12px; margin-top: 8px; border: 1px solid var(--line); border-radius: 10px; overflow-wrap: anywhere; }
.actions { display: flex; gap: 8px; }
</style>
