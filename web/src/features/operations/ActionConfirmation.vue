<script setup lang="ts">
import { tr } from "../../i18n.ts";
import { onUnmounted, ref, watch } from "vue";
import { commandLabel, type CommandRecord } from "../../workspace";
import type { Request } from "../../request";

export type ActionPreview = {
  operationId: string;
  tenant: string;
  device: string;
  seconds?: number;
  kind: "interval" | "command" | "replay";
  detail?: string;
  token: string;
  expires: number;
};
const props = defineProps<{ preview: ActionPreview; alertId: string; api: Request }>();
const emit = defineEmits<{ outcome: [value: string] }>();
const state = ref<"preview" | "cancelled" | "accepted">("preview");
const busy = ref(false);
const message = ref("");
watch(message, value => emit("outcome", value));
let commandId = "";
let version: number | undefined;
let timer: ReturnType<typeof setTimeout>;
let active = true;
let pendingRead: AbortController | undefined;
onUnmounted(() => { active = false; pendingRead?.abort(); clearTimeout(timer); });

let pollUntil = 0;
function schedulePoll() {
  const remaining = pollUntil - Date.now();
  if (remaining > 0) timer = setTimeout(() => void refresh(), Math.min(5000, remaining));
}

async function refresh() {
  clearTimeout(timer);
  pendingRead?.abort();
  pendingRead = new AbortController();
  const { signal } = pendingRead;
  const p = props.preview;
  try {
    if (p.kind === "command") {
      const cmd = await props.api<CommandRecord>(`/tenants/${encodeURIComponent(p.tenant)}/commands/${encodeURIComponent(commandId)}`, { signal });
      if (signal.aborted) return;
      message.value = `${tr("命令")} ${cmd.id} · ${commandLabel(cmd)}${cmd.result?.errorCode ? " · " + cmd.result.errorCode : ""}`;
      if (!["acked","failed","timeout","expired"].includes(cmd.status)) schedulePoll();
      else pollUntil = 0;
      return;
    }
    const shadow = await props.api<{
      version: number; inSync: boolean; desired: { reportIntervalSeconds?: number };
    }>(`/tenants/${encodeURIComponent(p.tenant)}/fleet/devices/${encodeURIComponent(p.device)}/shadow`, { signal });
    if (signal.aborted) return;
    if (shadow.version !== version || shadow.desired.reportIntervalSeconds !== p.seconds) {
      message.value = tr('期望配置已变更，请重新查询设备。');
    } else if (shadow.inSync) {
      message.value = `${tr("设备已上报并同步为")} ${p.seconds} ${tr("秒")}`;
    } else {
      message.value = tr('平台已保存，等待设备上报。');
      schedulePoll();
      return;
    }
    pollUntil = 0;
  } catch (e) {
    if (signal.aborted) return;
    schedulePoll();
    message.value = e instanceof Error ? e.message : tr('无法读取同步状态');
  }
}
async function confirm() {
  if (busy.value || state.value !== "preview") return;
  const p = props.preview;
  if (Date.now() >= p.expires * 1000) {
    state.value = "cancelled";
    message.value = tr('确认已过期，请重新提出修改。');
    return;
  }
  busy.value = true;
  try {
    const result = await props.api<{ version?: number; id?: string; message?: string }>(
      `/tenants/${encodeURIComponent(p.tenant)}/alerts/${encodeURIComponent(props.alertId)}/confirmations`,
      "POST", { token: p.token },
    );
    if (!active) return;
    commandId = result.id ?? "";
    version = result.version;
    state.value = "accepted";
    if (p.kind === "replay") { message.value = result.message ?? tr('请核对重放记录'); return; }
    message.value = tr('平台已受理，正在核对设备状态。');
    pollUntil = Date.now() + 60_000;
    await refresh();
  } catch (e) {
    message.value = e instanceof Error ? e.message : tr('确认失败，请核对操作状态');
  } finally { busy.value = false; }
}
</script>

<template>
  <section class="interval-action" :aria-label="tr('操作确认')">
    <strong>{{ preview.kind === "command" ? tr('下发设备指令') : preview.kind === "replay" ? tr('重放所选死信') : tr('修改采样周期 · ') + preview.seconds + tr(' 秒') }}</strong>
    <code v-if="preview.detail">{{ preview.detail }}</code>
    <div>{{ preview.tenant }} / {{ preview.device }}</div>
    <div v-if="state === 'preview'" class="actions">
      <button type="button" class="primary" :disabled="busy" @click="confirm">{{ tr('确认执行') }}</button>
      <button type="button" :disabled="busy" @click="state = 'cancelled'; message = tr('已取消')">{{ tr('取消') }}</button>
    </div>
    <div v-if="message" role="status">{{ message }}</div>
    <button v-if="state === 'accepted' && preview.kind !== 'replay'" type="button" @click="refresh()">{{ tr('刷新执行状态') }}</button>
  </section>
</template>

<style scoped>
.interval-action { display: grid; gap: 8px; padding: 12px; margin-top: 8px; border: 1px solid var(--line); border-radius: 10px; overflow-wrap: anywhere; }
.actions { display: flex; gap: 8px; }
</style>
