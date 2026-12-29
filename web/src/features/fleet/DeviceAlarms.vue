<script setup lang="ts">
import { can } from "../../permissions";
import { revealDetail } from "../../compactScreen";
import RecordTable from "../../RecordTable.vue";
import { stamp } from "../../workspace";
import { tr } from "../../i18n.ts";
import { useCursorPage } from "./cursorPage";
import { computed, reactive, ref } from "vue";
import { useAlarmRules } from "./useAlarmRules";
import { finishReads, refreshAfterCommit, useAction } from "../../composables/workspaceActions";
import type { Request } from "../../request";
import type { Grant } from "../../workspace";
import type { Alarm, Model, ModelSummary, Rule } from "./types";
import { useAlarmList } from "./alarmList";
import { modelKey, modelLabelFor } from "./modelCatalog";

const props = defineProps<{
  request: Request;
  grant: Grant;
  signal: AbortSignal;
  loadMoreModels: () => Promise<void>;
  models: ModelSummary[];
  definition: (id: string, version: number) => Promise<Model>;
  moreModels: boolean;
  loadModels: () => Promise<void>;
}>();
const emit = defineEmits<{ history: [Alarm] }>();
const { request, signal } = props;
const ruleAction = reactive(useAction(signal));
const alarmAction = reactive(useAction(signal));
const delivery = reactive(useAction(signal));
// Replacing a rule also closes its active alarms. Serialize that write with both lists.
const savingRule = ref(false);
const alarmBusy = computed(() => savingRule.value || alarmAction.busy);
const refreshDisabled = computed(() => ruleAction.busy || alarmBusy.value || delivery.busy);
const { alarms, nextAlarm, openedAlarm, loadAlarms, refreshOpenedAlarm, refreshLoadedAlarms } =
  useAlarmList(request);
const {
  rules,
  nextRule,
  rule,
  ruleModelKey,
  ruleModel,
  selectedMetric,
  thresholdHint,
  loadRules,
  chooseRuleModel,
  existingRule,
  resolvingRule,
  ruleConflict,
  awaitingRule,
  resetRule,
  lookupError,
  saveRule,
} = useAlarmRules(props);

async function createRule() {
  if (alarmBusy.value) return;
  savingRule.value = true;
  try {
    if (!(await saveRule())) return;
    ruleAction.message = tr('告警规则已启用');
    await refreshAfterCommit(() => finishReads(refreshLoadedAlarms(), loadRules()));
  } finally {
    savingRule.value = false;
  }
}
const confirmed = ref(new Set<string>());
const analyzing = ref(false);
function webhookEventLabel(event: string) {
  return (
    (
      {
        opened: tr('触发'),
        recovered: tr('恢复'),
        retired: tr('退役关闭'),
        rule_replaced: tr('规则替换关闭'),
      } as Record<string, string>
    )[event] ?? event
  );
}

type FailedDelivery = { id: string; alarmId: string; event: string; createdAt: string };
const { items: failedDeliveries, next: nextFailure, load: loadFailures } =
  useCursorPage<FailedDelivery>(request, "/webhook-failures", {}, "before");

const note = ref(""),
  question = ref(""),
  answer = ref("");
let analysisRevision = 0;
async function retryDelivery(item: FailedDelivery) {
  if (!globalThis.confirm(`${tr("补发告警")} #${item.alarmId} · ${webhookEventLabel(item.event)}?`))
    return;
  await request(`/webhook-failures/${item.id}/retries`, "POST");
  delivery.message = tr('已加入补发队列，等待接收端确认');
  await refreshAfterCommit(() => loadFailures());
}

const alarmDetail = ref<HTMLElement>();
function selectAlarm(alarm: Alarm) {
  analysisRevision++;
  analyzing.value = false;
  alarmAction.message = "";
  openedAlarm.value = alarm;
  void revealDetail(alarmDetail);
  note.value = question.value = answer.value = "";
}
async function confirmAlarm() {
  if (!openedAlarm.value || savingRule.value) return;
  const id = openedAlarm.value.id;
  await request("/alarms/" + id + "/confirmation", "POST", { note: note.value });
  confirmed.value.add(id);
  alarmAction.message = tr("告警已确认");
  await refreshAfterCommit(refreshOpenedAlarm);
  confirmed.value.delete(id);
}
async function analyze() {
  if (!openedAlarm.value || analyzing.value) return;
  const revision = ++analysisRevision;
  const id = openedAlarm.value.id;
  analyzing.value = true;
  answer.value = "";
  try {
    const result = await request<{ answer: string }>("/alarms/" + id + "/analysis", "POST", {
      question: question.value,
    });
    if (revision === analysisRevision) answer.value = result.answer;
  } catch (error) {
    if (revision === analysisRevision) answer.value = (error as Error).message;
  } finally {
    if (revision === analysisRevision) analyzing.value = false;
  }
}
const metricLabel = (r: Rule) =>
  r.metric === "offline"
    ? tr('设备离线')
    : (props.models.find((m) => m.id === r.productId && m.version === r.modelVersion)?.metricLabels[
        r.metric
      ] ?? r.metric);
function load(refresh = false) {
  if (refreshDisabled.value) return;
  const preserveSelection = refresh && openedAlarm.value;
  void ruleAction.run(async () => {
    await loadRules();
    if (preserveSelection) return;
    await props.loadModels();
    const current = props.models.find((m) => modelKey(m) === ruleModelKey.value) ?? props.models[0];
    await chooseRuleModel(current ? modelKey(current) : "");
  });
  void alarmAction.run(() => openedAlarm.value ? refreshLoadedAlarms() : loadAlarms());
  void delivery.run(() => loadFailures());
}
defineExpose({ load, refreshDisabled });
</script>

<template>
  <div class="fleet-panels">
    <section>
      <h2>{{ tr('业务规则') }}</h2>
      <p v-if="ruleAction.failure" class="error" role="alert">{{ ruleAction.failure }}</p>
      <p v-if="ruleAction.message" role="status">{{ ruleAction.message }}</p>
      <form v-if="can(grant,'alarm:rule:create') || can(grant,'alarm:rule:update')" class="filterbar lookup" @submit.prevent="ruleAction.run(createRule)">
        <label
          >{{ tr('产品与版本') }}<select
            :value="ruleModelKey"
            :disabled="ruleAction.busy"
            @change="ruleAction.run(() => chooseRuleModel(($event.target as HTMLSelectElement).value))"
          >
            <option v-for="m in models" :key="modelKey(m)" :value="modelKey(m)">
              {{ m.label }} · v{{ m.version }}
            </option>
          </select></label
        >
        <button v-if="moreModels" type="button" :disabled="ruleAction.busy" @click="ruleAction.run(loadMoreModels)">
          {{ tr('加载更多模型') }}
        </button>
        <label
          >{{ tr('条件') }}<select v-model="rule.metric" :disabled="ruleAction.busy">
            <option v-for="m in ruleModel?.metrics" :key="m.key" :value="m.key">
              {{ m.label }}
            </option>
            <option value="offline">{{ tr('设备离线') }}</option>
          </select></label
        >
        <label v-if="rule.metric !== 'offline'"
          >{{ tr('方向') }}<select v-model="rule.direction" :disabled="ruleAction.busy || resolvingRule || awaitingRule">
            <option value="above">{{ tr('高于') }}</option>
            <option value="below">{{ tr('低于') }}</option>
          </select></label
        >
        <label v-if="rule.metric !== 'offline'"
          >{{ tr('阈值') }}<input
            v-model.number="rule.threshold"
            :min="selectedMetric?.min"
            :max="selectedMetric?.max"
            :disabled="ruleAction.busy || resolvingRule || awaitingRule"
            type="number"
            required
            step="any"
        /></label>
        <label
          >{{ tr('持续秒数') }}<input
            v-model.number="rule.durationSeconds"
            :disabled="ruleAction.busy || resolvingRule || awaitingRule"
            type="number"
            min="1"
            max="86400"
            required
        /></label>
        <template v-if="ruleConflict && !resolvingRule">
          <span role="alert" class="error">{{ tr("规则已变更，请核对当前规则和草稿") }}</span>
          <span v-if="existingRule">{{ existingRule.direction === "above" ? tr("高于") : tr("低于") }}
            {{ existingRule.threshold }} · {{ existingRule.durationSeconds }} {{ tr("秒") }}</span>
          <button type="button" :disabled="ruleAction.busy" @click="resetRule">{{ tr("使用最新规则") }}</button>
        </template>
        <span v-if="thresholdHint" role="alert" class="error">{{ thresholdHint }}</span>
        <button v-if="can(grant, existingRule ? 'alarm:rule:update' : 'alarm:rule:create')" :disabled="ruleAction.busy || alarmBusy || !ruleModel || resolvingRule || awaitingRule || ruleConflict || !!thresholdHint">
          {{ existingRule ? tr('替换规则') : tr('添加规则') }}
        </button>
      </form>
      <p v-if="lookupError" role="alert">{{ lookupError }}</p>
      <RecordTable v-if="rules.length">
        <thead>
          <tr>
            <th>{{ tr('产品') }}</th>
            <th>{{ tr('条件') }}</th>
            <th>{{ tr('持续') }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in rules" :key="r.id">
            <td>{{ modelLabelFor(models, r.productId, r.modelVersion) }} · v{{ r.modelVersion }}</td>
            <td>
              {{ metricLabel(r)
              }}<span v-if="r.metric !== 'offline'">
                {{ r.direction === "above" ? tr('高于') : tr('低于') }} {{ r.threshold }}</span
              >
            </td>
            <td>{{ r.durationSeconds }} {{ tr('秒') }}</td>
          </tr>
        </tbody>
      </RecordTable>
      <p v-else class="muted">{{ tr('尚未配置规则') }}</p>
      <button v-if="nextRule" :disabled="ruleAction.busy" @click="ruleAction.run(() => loadRules(true))">
        {{ tr('加载更多规则') }}
      </button>
    </section>
    <section class="grid">
      <h2 class="padded">{{ tr('设备告警记录') }}</h2>
      <p v-if="alarmAction.message" role="status">{{ alarmAction.message }}</p>
      <p v-if="alarmAction.failure" class="error" role="alert">{{ alarmAction.failure }}</p>
      <RecordTable v-if="alarms.length">
        <thead>
          <tr>
            <th>{{ tr('告警') }}</th>
            <th>{{ tr('设备') }}</th>
            <th>{{ tr('触发时间') }}</th>
            <th>{{ tr('处理状态') }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="alarm in alarms" :key="alarm.id">
            <td>
              <button class="record-button" :disabled="alarmBusy" @click="selectAlarm(alarm)">
                {{ metricLabel(alarm.rule) }} · #{{ alarm.id }}
              </button>
            </td>
            <td>{{ alarm.deviceId }}</td>
            <td>{{ stamp(alarm.openedAt) }}</td>
            <td>
              {{ alarm.retiredAt ? tr('已关闭') : alarm.recoveredAt ? tr('已恢复') : tr('持续中') }} ·
              {{ alarm.confirmedAt ? tr('已确认') : tr('待确认') }}
            </td>
          </tr>
        </tbody>
      </RecordTable>
      <p v-else class="empty">{{ tr('暂无设备告警') }}</p>
      <button v-if="nextAlarm" :disabled="alarmBusy" @click="alarmAction.run(() => loadAlarms(true))">
        {{ tr('加载更多') }}
      </button>
    </section>
    <section class="grid">
      <h2 class="padded">{{ tr('通知投递失败') }}</h2>
      <p v-if="delivery.failure" class="error" role="alert">{{ delivery.failure }}</p>
      <p v-if="delivery.message" role="status">{{ delivery.message }}</p>
      <RecordTable v-if="failedDeliveries.length">
        <thead>
          <tr>
            <th>{{ tr('事件 ID') }}</th>
            <th>{{ tr('设备告警') }}</th>
            <th>{{ tr('事件时间') }}</th>
            <th v-if="can(grant,'webhook:retry')">{{ tr('操作') }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="item in failedDeliveries" :key="item.id">
            <td>{{ item.id }}</td>
            <td>#{{ item.alarmId }} · {{ webhookEventLabel(item.event) }}</td>
            <td>{{ stamp(item.createdAt) }}</td>
            <td v-if="can(grant,'webhook:retry')">
              <button :disabled="delivery.busy" @click="delivery.run(() => retryDelivery(item))">{{ tr('补发通知') }}</button>
            </td>
          </tr>
        </tbody>
      </RecordTable>
      <p v-else class="empty">{{ tr('暂无重试耗尽的通知') }}</p>
      <button v-if="nextFailure" :disabled="delivery.busy" @click="delivery.run(() => loadFailures(true))">
        {{ tr('加载更多通知') }}
      </button>
    </section>
    <section v-if="openedAlarm" ref="alarmDetail" tabindex="-1">
      <h2>{{ openedAlarm.deviceId }} · {{ metricLabel(openedAlarm.rule) }}</h2>
      <dl>
        <dt>{{ tr('触发') }}</dt>
        <dd>{{ stamp(openedAlarm.openedAt) }}</dd>
        <dt>{{ tr('实测') }}</dt>
        <dd>{{ openedAlarm.value ?? "—" }}</dd>
        <dt>{{ openedAlarm.retiredAt ? tr('关闭') : tr('恢复') }}</dt>
        <dd>{{ stamp(openedAlarm.retiredAt || openedAlarm.recoveredAt) }}</dd>
        <dt>{{ tr('确认') }}</dt>
        <dd>{{ openedAlarm.confirmedBy || "—" }} {{ stamp(openedAlarm.confirmedAt) }}</dd>
      </dl>
      <p v-if="openedAlarm.note">{{ openedAlarm.note }}</p>
      <button :disabled="alarmBusy" @click="emit('history', openedAlarm!)">{{ tr('查看告警时段曲线') }}</button>
      <form
        v-if="can(grant,'alarm:confirm') && !openedAlarm.confirmedAt && !confirmed.has(openedAlarm.id)"
        class="filterbar lookup"
        @submit.prevent="alarmAction.run(confirmAlarm)"
      >
        <label>{{ tr('处理记录') }}<input v-model="note" :disabled="alarmBusy" maxlength="300" /></label
        ><button :disabled="alarmBusy">{{ tr('确认告警') }}</button>
      </form>
      <form v-if="can(grant,'alarm:analyze')" class="filterbar lookup" @submit.prevent="analyze">
        <label
          >{{ tr('向 AI 告警助手追问') }}<input
            v-model="question"
            maxlength="300"
            :placeholder="tr('例如，接下来应核对什么？')"
        /></label>
        <button :disabled="analyzing">{{ analyzing ? tr('分析中…') : tr('分析此告警') }}</button>
      </form>
      <pre v-if="answer" class="fleet-answer" role="status">{{ answer }}</pre>
    </section>
  </div>
</template>

<style scoped>
.fleet-answer {
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
</style>
