<script setup lang="ts">
import { can } from "../../permissions";
import { useVersionedDraft } from "../../composables/useVersionedDraft";
import PendingSubmissions from "./PendingSubmissions.vue";
import { useJournal } from "./useJournal";
import { locale, tr } from "../../i18n.ts";
import { ref, watch } from "vue";
import { createSubmission } from "./submission";
import { useSiteDate } from "./useSiteDate";
import { refreshAfterCommit, useWorkspaceActions } from "../../composables/workspaceActions";
import type { Request } from "../../request";
import type { Grant } from "../../workspace";
import type { Metric } from "./types";
import ForecastResult from "./ForecastResult.vue";
import StorageSettings from "./StorageSettings.vue";
import {
  newStorage,
  zones, browserZone,
  type InsightWorkspace,
  type Profile,
  type Review,
  type Run,
  type Scenario,
} from "./insights";

const props = defineProps<{
  api: Request;
  base: string;
  metric: Metric;
  refreshKey: number;
  grant: Grant;
}>();
const workspace = ref<InsightWorkspace>(),
  result = ref<Run>(),
  review = ref<Review>();
const { request, busy, failure: error, run: act, signal } = useWorkspaceActions(props.api, props.base);
const { entries, journal } = useJournal(props.base + "/runs", props.api, signal);
const draft = useVersionedDraft<Profile | undefined, number>(undefined, 0);
const { value: profile, dirty, conflict } = draft;
const { target, maxDate: tomorrow, submissionDate } = useSiteDate(() => profile.value?.timeZone, 1);
const question = ref(""),
  selected = ref("");
const suggestion = ref<{ explanation: string; scenario: Scenario }>(),
  scenario = ref<Scenario>({});
function clearRun() {
  result.value = undefined;
  review.value = undefined;
  suggestion.value = undefined;
  question.value = "";
}

function acceptProfile(latest: Profile, reset = true) {
  if ((reset || !dirty.value) && latest.revision !== profile.value?.revision) {
    scenario.value = {};
    clearRun();
    selected.value = "";
  }
  draft.sync(JSON.parse(JSON.stringify(latest)), latest.revision, reset);
}
async function load() {
  const latest = await request<InsightWorkspace>("");
  if (!latest.profile.revision) latest.profile.timeZone = browserZone;
  workspace.value = latest;
  acceptProfile(latest.profile, false);
}
watch(() => props.refreshKey, () => {
  if (workspace.value && !busy.value) void act(load);
});
async function save() {
  if (conflict.value) return;
  const saved = await request<Profile>("", "PUT", profile.value);
  workspace.value!.profile = saved;
  acceptProfile(saved);
  await refreshAfterCommit(load);
}
const submitForecast = createSubmission(
  (draft: { date: string; revision: number; scenario: Scenario }) =>
    ({ id: crypto.randomUUID(), ...draft }),
  body => journal.post<Run>(body),
  journal,
  run => {
    clearRun();
    result.value = run;
    selected.value = run.summary.id;
  },
);
async function generate() {
  await submitForecast({
    date: submissionDate(),
    revision: profile.value!.revision,
    scenario: profile.value!.storage ? { ...scenario.value } : {},
  });
  await refreshAfterCommit(load);
}
async function openRun() {
  clearRun();
  if (!selected.value) return;
  result.value = await request<Run>("/runs/" + selected.value);
}
async function ask() {
  suggestion.value = undefined;
  suggestion.value = await request(
    "/runs/" + selected.value + "/suggestions",
    "POST",
    { question: question.value },
  );
}
async function evaluate() {
  review.value = await request(
    "/runs/" + selected.value + "/review",
  );
}
</script>
<template>
  <details
    class="insight"
    @toggle="
      (e) => {
        if ((e.target as HTMLDetailsElement).open && !workspace) act(load);
      }
    "
  >
    <summary>{{ tr('测点预测 ·') }} {{ metric.label }}</summary>
    <p v-if="error" role="alert">
      {{ error }} <button v-if="!workspace" @click="act(load)">{{ tr('重试') }}</button>
    </p>
    <template v-if="profile && workspace">
      <PendingSubmissions v-if="can(grant,'forecast:run')" :entries="entries" :journal="journal" :busy="busy"
        @inspect="item => act(async () => { selected = item.id; await openRun() })" />
      <button type="button" :disabled="busy" @click="act(load)">{{ tr('重新读取预测配置') }}</button>
      <div v-if="conflict" role="status">
        {{ tr('草稿基于 v') }}{{ profile.revision }}{{ tr('，当前配置 v') }}{{ workspace.profile.revision }}。
        <details>
          <summary>{{ tr('对比配置') }}</summary>
          <h4>{{ tr('当前配置') }}</h4><pre>{{ JSON.stringify(workspace.profile, null, 2) }}</pre>
          <h4>{{ tr('我的草稿') }}</h4><pre>{{ JSON.stringify(profile, null, 2) }}</pre>
        </details>
        <button :disabled="busy" @click="acceptProfile(workspace.profile)">{{ tr('放弃草稿，使用最新预测配置') }}</button>
      </div>
      <form @submit.prevent="act(save)">
        <fieldset :disabled="busy || !can(grant,'forecast:configure')">
          <legend>{{ tr('预测配置') }}</legend>
          <div class="filterbar">
            <label
              >{{ tr('预测方法') }}<select v-model="profile.provider">
                <option value="local">{{ tr('本地同类日预测') }}</option>
                <option value="external" :disabled="!workspace.externalEnabled">
                  {{ tr('外部时序模型') }}
                </option>
              </select></label
            >
            <label
              >{{ tr('时段长度') }}<select v-model.number="profile.intervalMinutes">
                <option v-for="n in [15, 30, 60]" :key="n" :value="n">
                  {{ n }} {{ tr('分钟') }}
                </option>
              </select></label
            >
            <label
              >{{ tr('站点时区') }}<select v-model="profile.timeZone" required>
                <option v-for="zone in new Set([profile.timeZone,...zones])" :key="zone">{{ zone }}</option>
              </select></label>
            <label v-if="metric.unit === 'kW'"
              ><input
                type="checkbox"
                :checked="!!profile.storage"
                @change="
                  profile.storage = profile.storage ? undefined : newStorage(locale === 'en' ? 'USD' : 'CNY')
                "
              />
              {{ tr('启用储能计划') }}</label
            >
          </div>
          <StorageSettings v-if="profile.storage" v-model="profile.storage" />
          <button v-if="can(grant,'forecast:configure')" :disabled="conflict || (!dirty && !!profile.revision)">
            {{ tr('保存配置') }}
          </button>
        </fieldset>
      </form>
      <form
        v-if="profile.revision && can(grant, 'forecast:run')"
        class="filterbar lookup"
        @submit.prevent="act(generate)"
      >
        <label
          >{{ tr('站点目标日期') }}<input
            type="date"
            v-model="target" :disabled="busy"
            :max="tomorrow"
            required
        /></label>
        <template v-if="profile.storage">
          <label
            >{{ tr('备用电量覆盖 (%)') }}<input
              type="number"
              min="0"
              :max="profile.storage.initialPct"
              step="any"
              :value="scenario.reservePct" :disabled="busy"
              :placeholder="tr('沿用配置')"
              @input="
                scenario.reservePct =
                  ($event.target as HTMLInputElement).value === ''
                    ? undefined
                    : Number(($event.target as HTMLInputElement).value)
              "
          /></label>
          <label
            >{{ tr('停产后负荷按零估算') }}<select v-model="scenario.shutdownHour" :disabled="busy">
              <option :value="undefined">{{ tr('全天正常运行') }}</option>
              <option v-for="h in 24" :key="h" :value="h - 1">
                {{ h - 1 }} {{ tr('时起') }}
              </option>
            </select></label
          > </template
        ><button class="primary" :disabled="busy || dirty">
          {{ tr('生成') }}{{ profile.storage ? tr('储能建议') : tr('预测') }}
        </button>
      </form>
      <label v-if="workspace.recent.length"
        >{{ tr('最近记录') }}
        <select v-model="selected" :disabled="busy" @change="act(openRun)">
          <option value="">{{ tr('选择记录') }}</option>
          <option v-for="r in workspace.recent" :key="r.id" :value="r.id">
            {{ r.date }} · {{ new Date(r.createdAt).toLocaleString(locale) }}
          </option>
        </select></label
      >
      <template v-if="result">
        <ForecastResult
          :result="result"
          :review="review"
          :metric-label="metric.label"
          :busy="busy"
          @evaluate="act(evaluate)"
        />
        <form
          v-if="workspace.chatEnabled && can(grant,'forecast:ask')"
          class="filterbar lookup"
          @submit.prevent="act(ask)"
        >
          <label
            >{{ tr('询问 AI 助手') }}<input
              v-model="question"
              maxlength="500"
              required
              :placeholder="tr('解释这份预测或建议')" /></label
          ><button :disabled="busy">{{ tr('提问') }}</button>
        </form>
        <div v-if="suggestion">
          <p>{{ suggestion.explanation }}</p>
          <template
            v-if="
              suggestion.scenario.reservePct !== undefined ||
              suggestion.scenario.shutdownHour !== undefined
            "
            ><p>
              {{ tr('建议调整：') }}<span
                v-if="suggestion.scenario.reservePct !== undefined"
                >{{ tr('备用电量') }} {{ suggestion.scenario.reservePct }}% </span
              ><span v-if="suggestion.scenario.shutdownHour !== undefined"
                >{{ tr('从') }} {{ suggestion.scenario.shutdownHour }} {{ tr('时起停产') }}</span
              >
            </p>
            <button
              v-if="can(grant,'forecast:run')"
              :disabled="
                busy || dirty || !profile.storage || result.profile.revision !== profile.revision
              "
              @click="
                scenario = { ...result.scenario, ...suggestion.scenario };
                target = result.summary.date;
                act(generate);
              "
            >
              {{ tr('按建议重新计算') }}
            </button></template
          >
        </div>
      </template></template
    >
  </details>
</template>
<style scoped>
.insight {
  margin-top: 18px;
  border-top: 1px solid var(--border);
  padding-top: 14px;
}
summary {
  cursor: pointer;
  font-weight: 600;
}
.insight fieldset {
  margin: 12px 0;
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 12px;
}
</style>
