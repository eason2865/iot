<script setup lang="ts">
import { locale, tr } from "../../i18n.ts";
import { computed, ref, watch } from "vue";
import { useWorkspaceActions } from "./workspaceActions";
import type { Request } from "../../request";
import type { Grant } from "../../workspace";
import type { Metric } from "./types";
import StorageSettings from "./StorageSettings.vue";
import {
  newStorage,
  siteDay,
  slotLabel, slotTime, zones, browserZone,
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
  profile = ref<Profile>(),
  result = ref<Run>(),
  review = ref<Review>();
const { request, busy, failure: error, run: act } = useWorkspaceActions(props.api, props.base);
// Keep a user-selected calendar date separate from the site-relative default.
const selectedDate = ref<string>();
const target = computed({
  get: () => selectedDate.value ?? siteDay(profile.value?.timeZone ?? browserZone, 1),
  set: (date: string) => { selectedDate.value = date; },
});
const question = ref(""),
  selected = ref("");
const suggestion = ref<{ explanation: string; scenario: Scenario }>(),
  scenario = ref<Scenario>({});
const dirty = computed(
  () =>
    JSON.stringify(workspace.value?.profile) !== JSON.stringify(profile.value),
);
const format = (v: number) =>
  v.toLocaleString(locale, { maximumFractionDigits: 3 });
function money(value:number) {
  return new Intl.NumberFormat(locale, { style: "currency", currencyDisplay:"code", currency:result.value!.profile.storage!.currency }).format(value);
}
function clearRun() {
  result.value = undefined;
  review.value = undefined;
  suggestion.value = undefined;
  question.value = "";
}

const conflict = computed(() =>
  !!workspace.value && !!profile.value && workspace.value.profile.revision !== profile.value.revision,
);
function acceptProfile(latest: Profile) {
  if (latest.revision !== profile.value?.revision) {
    scenario.value = {};
    clearRun();
    selected.value = "";
  }
  profile.value = JSON.parse(JSON.stringify(latest)) as Profile;
}
async function load() {
  const latest = await request<InsightWorkspace>("");
  if (!latest.profile.revision) latest.profile.timeZone = browserZone;
  const keepDraft = dirty.value;
  workspace.value = latest;
  if (!keepDraft) acceptProfile(latest.profile);
}
watch(() => props.refreshKey, () => {
  if (workspace.value && !busy.value) void act(load);
});
async function save() {
  if (conflict.value) return;
  const saved = await request<Profile>("", "PUT", profile.value);
  workspace.value!.profile = saved;
  acceptProfile(saved);
  await load();
}
let pending: { body: string; id: string } | undefined;
async function generate() {
  const input = {
    date: target.value,
    revision: profile.value!.revision,
    scenario: profile.value!.storage ? { ...scenario.value } : {},
  };
  const body = JSON.stringify(input);
  if (pending?.body !== body) pending = { body, id: crypto.randomUUID() };
  const run = await request<Run>("/runs", "POST", {
    id: pending.id,
    ...input,
  });
  await load();
  pending = undefined;
  clearRun();
  result.value = run;
  selected.value = run.summary.id;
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
const windows = computed(() => {
  const run = result.value;
  if (!run?.profile.storage) return [];
  const minutes = run.profile.intervalMinutes;
  const spans: { start: number; end: number; mode: string; energy: number }[] =
    [];
  run.powerKw.forEach((kw, slot) => {
    if (Math.abs(kw) < 1e-8) return;
    const mode = kw > 0 ? tr('放电') : tr('充电');
    const energy = (Math.abs(kw) * minutes) / 60;
    const previous = spans[spans.length - 1];
    if (previous?.end === slot && previous.mode === mode) {
      previous.end++;
      previous.energy += energy;
    } else spans.push({ start: slot, end: slot + 1, mode, energy });
  });
  return spans;
});
const paths = computed(() => {
  const r = result.value;
  if (!r) return [];
  const series = [
    r.forecast,
    ...(review.value ? [review.value.actual] : [r.baselineForecast]),
  ];
  const lo = Math.min(...series.flat()),
    hi = Math.max(...series.flat());
  return series.map((values) =>
    values
      .map(
        (v, i) =>
          6 +
          (i * 708) / (values.length - 1) +
          "," +
          (hi === lo ? 67 : 126 - ((v - lo) * 118) / (hi - lo)),
      )
      .join(" "),
  );
});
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
        <fieldset :disabled="busy || !grant.write">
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
          <button v-if="grant.write" :disabled="conflict || (!dirty && !!profile.revision)">
            {{ tr('保存配置') }}
          </button>
        </fieldset>
      </form>
      <form
        v-if="profile.revision && grant.write"
        class="filterbar lookup"
        @submit.prevent="act(generate)"
      >
        <label
          >{{ tr('站点目标日期') }}<input
            type="date"
            v-model="target"
            :max="siteDay(profile.timeZone, 1)"
            required
        /></label>
        <template v-if="profile.storage">
          <label
            >{{ tr('备用电量覆盖 (%)') }}<input
              type="number"
              min="0"
              :max="profile.storage.initialPct"
              step="any"
              :value="scenario.reservePct"
              :placeholder="tr('沿用配置')"
              @input="
                scenario.reservePct =
                  ($event.target as HTMLInputElement).value === ''
                    ? undefined
                    : Number(($event.target as HTMLInputElement).value)
              "
          /></label>
          <label
            >{{ tr('停产后负荷按零估算') }}<select v-model="scenario.shutdownHour">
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
        <h3>{{ result.summary.date }} · {{ metric.label }}{{ tr('预测') }}</h3>
        <p class="muted">
          {{ result.model }} · {{ result.profile.intervalMinutes }} {{ tr('分钟 · 配置 v') }}{{ result.profile.revision }} · {{ result.unit }}
        </p>
        <p v-if="result.profile.storage">
          {{ tr('相对固定峰谷计划预计增益') }}
          <strong>{{ money(result.estimatedGain) }}</strong>
        </p>
        <div v-if="result.profile.storage" class="plan-windows">
          <span v-for="span in windows" :key="span.start"
            ><b>{{ span.mode }}</b>
            {{ slotLabel(span.start, result) }}–{{
              slotLabel(span.end, result)
            }}
            · {{ format(span.energy) }} kWh</span
          >
          <span v-if="!windows.length">{{ tr('建议全天待机') }}</span>
        </div>
        <div class="legend">
          <span>{{ tr('预测') }}</span><span>{{ review ? tr('实测') : tr('基线预测') }}</span>
        </div>
        <svg
          viewBox="0 0 720 136"
          class="curve"
          role="img"
          :aria-label="metric.label + tr('预测对比曲线')"
        >
          <polyline
            v-for="(points, i) in paths"
            :key="i"
            :points="points"
            :class="{ comparison: i === 1 }"
          />
        </svg>
        <div class="axis">
          <span v-for="i in [0, Math.floor(result.forecast.length / 2), result.forecast.length]" :key="i">{{ slotLabel(i, result) }}</span>
        </div>
        <button
          :disabled="busy || Date.now() < slotTime(result,result.forecast.length)"
          @click="act(evaluate)"
        >
          {{ tr('按目标日实测复盘') }}
        </button>
        <p v-if="review">
          {{ tr('平均绝对误差') }} {{ format(review.mae) }} {{ result.unit }}{{ tr('，基线') }}
          {{ format(review.baselineMae) }} {{ result.unit
          }}<template v-if="result.profile.storage">
            {{ tr('· 计划电费') }} {{ money(review.planCost) }}{{ tr('，固定峰谷') }} {{
              money(review.fixedCost)
            }}{{ tr('，节省') }} {{ money(review.fixedCost - review.planCost) }}</template
          >
        </p>
        <details>
          <summary>{{ tr('分时预测与计划') }}</summary>
          <div class="scroll">
            <table>
              <thead>
                <tr>
                  <th>{{ tr('当地时间') }}</th>
                  <th>{{ tr('预测') }} {{ result.unit }}</th>
                  <th>{{ tr('基线') }}</th>
                  <th v-if="review">{{ tr('实测') }}</th>
                  <template v-if="result.profile.storage"
                    ><th>{{ tr('建议 kW（正放负充）') }}</th>
                    <th>{{ tr('固定计划 kW') }}</th>
                    <th>{{ tr('期末电量 %') }}</th></template
                  >
                </tr>
              </thead>
              <tbody>
                <tr v-for="(v, i) in result.forecast" :key="i">
                  <td>{{ slotLabel(i, result) }}</td>
                  <td>{{ format(v) }}</td>
                  <td>{{ format(result.baselineForecast[i]) }}</td>
                  <td v-if="review">{{ format(review.actual[i]) }}</td>
                  <template v-if="result.profile.storage"
                    ><td>{{ format(result.powerKw[i]) }}</td>
                    <td>{{ format(result.fixedPowerKw[i]) }}</td>
                    <td>{{ format(result.socPct[i]) }}</td></template
                  >
                </tr>
              </tbody>
            </table>
          </div>
        </details>
        <form
          v-if="workspace.chatEnabled && grant.write"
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
              v-if="grant.write"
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
.plan-windows {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin: 8px 0 14px;
}
.plan-windows span {
  padding: 6px 10px;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 13px;
}
.plan-windows b {
  color: var(--accent);
}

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
.curve {
  width: 100%;
  height: 145px;
  background: var(--nav);
}
.curve polyline {
  fill: none;
  stroke: var(--accent);
  stroke-width: 2;
}
.curve .comparison {
  stroke: var(--blue);
  stroke-dasharray: 5 4;
  stroke-width: 1.5;
}
.legend,
.axis {
  display: flex;
  gap: 16px;
  font-size: 12px;
  color: var(--muted);
}
.legend span:first-child,
strong {
  color: var(--accent);
}
.legend span + span {
  color: var(--blue);
}
.axis {
  justify-content: space-between;
}
.scroll {
  max-height: 350px;
  overflow: auto;
}
details details {
  margin: 12px 0;
}
</style>
