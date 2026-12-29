<script setup lang="ts">
import { can } from "../../permissions";
import { tr } from "../../i18n.ts";
import { ref, watch } from "vue";
import { Search } from "@lucide/vue";
import RecordButton from "../../RecordButton.vue";
import CommandTimeline from "./CommandTimeline.vue";
import CommandTable from "./CommandTable.vue";
import { usePageRequest } from "../../composables/usePageRequest";
import { formatPayload, type Request } from "../../request";
import {
  commandLabel,
  commandStates,
  stamp,
  type CommandRecord,
  type CommandTrace,
  type Grant,
  type Page,
} from "../../workspace";

const props = defineProps<{
  base: string;
  id: string;
  grant: Grant;
  api: Request;
  refreshKey: number;
}>();
const emit = defineEmits<{ navigate: [section: string, id: string] }>();
type Diagnosis = {
  finding: string;
  trace: CommandTrace;
  metrics: { state: string; allWorkerTargetsUp?: boolean };
  modelAdvice?: string;
  modelStatus: string;
};
const labels: Record<string, string> = {
  partial: tr('追踪证据不完整'),
  ok: tr('已获取'),
  no_data: tr('暂无采样'),
  unavailable: tr('暂不可用'),
  disabled: tr('未启用'),
};

const commands = ref<CommandRecord[]>([]),
  command = ref<CommandRecord>(),
  diagnosis = ref<Diagnosis>();
const filterStatus = ref(""),
  filterDevice = ref(""),
  appliedDevice = ref(""),
  next = ref("");
const remaining = ref<number>();
watch(command, (value, _, onCleanup) => {
  remaining.value = undefined;
  if (!value?.expiresAt || !["created", "published"].includes(value.status)) return;
  const deadline = Date.parse(value.expiresAt);
  if (!Number.isFinite(deadline)) return;
  const update = () => Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
  remaining.value = update();
  if (!remaining.value) return;
  const timer = setInterval(() => {
    remaining.value = update();
    if (!remaining.value) clearInterval(timer);
  }, 1000);
  onCleanup(() => clearInterval(timer));
});
const diagnosing = ref(false);
const { busy, error, run } = usePageRequest();
defineExpose({ refreshDisabled: busy });
function load(more = false) {
  return run(async (current, signal) => {
    if (!more) {
      next.value = "";
      commands.value = [];
      command.value = undefined;
      diagnosis.value = undefined;
    }
    if (props.id) {
      const result = await props.api<CommandRecord>(
        props.base + "/commands/" + encodeURIComponent(props.id),
        { lossless: true, signal },
      );
      if (current()) command.value = result;
      return;
    }
    const params = new URLSearchParams({ pageSize: "25" });
    if (more) params.set("cursor", next.value);
    if (filterStatus.value) params.set("status", filterStatus.value);
    if (appliedDevice.value) params.set("deviceId", appliedDevice.value);
    const page = await props.api<Page<CommandRecord>>(
      props.base + "/commands?" + params, { signal },
    );
    if (current()) {
      commands.value.push(...page.items);
      next.value = page.nextCursor || "";
    }
  });
}
function diagnose() {
  diagnosing.value = true;
  return run(async (current, signal) => {
    try {
      const result = await props.api<Diagnosis>(
        props.base + "/commands/" + encodeURIComponent(props.id) + "/diagnoses",
        { method: "POST", signal },
        {},
      );
      if (current()) diagnosis.value = result;
    } finally {
      if (current()) diagnosing.value = false;
    }
  });
}
watch(
  () => props.refreshKey,
  () => load(),
  { immediate: true },
);
</script>
<template>
  <form
    v-if="!id"
    class="lookup filterbar"
    @submit.prevent="
      appliedDevice = filterDevice;
      load();
    "
  >
    <label
      >{{ tr('命令状态') }}<select
        :aria-label="tr('命令状态')"
        v-model="filterStatus"
        @change="
          appliedDevice = filterDevice;
          load();
        "
      >
        <option value="">{{ tr('全部状态') }}</option>
        <option v-for="(label, key) in commandStates" :key="key" :value="key">
          {{ label }}
        </option>
      </select></label
    ><label
      >{{ tr('设备 ID') }}<input
        v-model.trim="filterDevice"
        :placeholder="tr('完整设备 ID')" /></label
    ><button><Search />{{ tr('查询') }}</button>
  </form>
  <p v-if="error" class="error" role="alert">{{ error }}</p>
  <section v-if="command">
    <div class="deviceHead">
      <h2>{{ command.id }}</h2>
      <span class="pill" :data-state="command.status">{{ commandLabel(command) }}</span>
    </div>
    <dl>
      <dt>{{ tr('设备') }}</dt>
      <dd>
        <RecordButton v-if="can(grant, 'device:view')" @click="emit('navigate', 'devices', command.deviceId)">
          {{ command.deviceId }}
        </RecordButton>
        <span v-else>{{ command.deviceId }}</span>
      </dd>
      <template v-if="command.expiresAt">
        <dt>{{ tr('下发截止') }}</dt>
        <dd>
          {{ stamp(command.expiresAt) }}
          <span v-if="remaining !== undefined">
            {{ remaining ? tr('剩余 ') + remaining + tr(' 秒') : tr('已到期，请刷新查看最终状态') }}
          </span>
        </dd>
      </template>
      <dt>{{ tr('更新时间') }}</dt>
      <dd>{{ stamp(command.updatedAt) }}</dd>
    </dl>
    <h3>{{ tr('下发载荷') }}</h3>
    <pre>{{ formatPayload(command.payload, 2) }}</pre>
    <h3>{{ tr('执行结果') }}</h3>
    <p v-if="command.status === 'timeout' && !command.result" class="muted">
      <template v-if="command.timeoutReason === 'delivery_unknown'">{{ tr('未记录 MQTT 发布确认，设备可能已收到命令。') }}</template>
      <template v-else>{{ tr('未在期限内收到设备回执。') }}</template>
      {{ tr('请先核实设备状态，再决定是否重发。') }}
    </p>
    <pre>{{
      command.result ? formatPayload(command.result, 2) : tr('暂无设备回执')
    }}</pre>
    <button
      v-if="can(grant, 'command:diagnose')"
      class="primary"
      @click="diagnose"
      :disabled="diagnosing"
    >
      {{ diagnosing ? tr('正在取证…') : tr('诊断命令') }}
    </button>
  </section>
  <section v-if="diagnosis">
    <h2>{{ tr('命令诊断') }}</h2>
    <p>{{ diagnosis.finding }}</p>
    <CommandTimeline :trace="diagnosis.trace" />
    <p>
      {{ tr('Worker 指标 ·') }}
      {{
        diagnosis.metrics.allWorkerTargetsUp === undefined
          ? labels[diagnosis.metrics.state]
          : diagnosis.metrics.allWorkerTargetsUp
            ? tr('抓取正常')
            : tr('部分抓取失败')
      }}
    </p>
    <h3>{{ tr('模型建议') }}</h3>
    <p>{{ diagnosis.modelAdvice || labels[diagnosis.modelStatus] }}</p>
  </section>
  <section v-if="!id" class="grid">
    <CommandTable
      :rows="commands"
      @open="emit('navigate', 'commands', $event)"
    />
    <div v-if="!busy && !error && !commands.length" class="empty">{{ tr('暂无记录') }}</div>
    <button v-if="next" :disabled="busy" @click="load(true)">{{ tr('加载更多') }}</button>
  </section>
  <p v-if="busy && !diagnosing" role="status">{{ tr('正在读取…') }}</p>
</template>
