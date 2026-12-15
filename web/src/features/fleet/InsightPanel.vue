<script setup lang="ts">
import { computed, ref, watch } from "vue";
import { useWorkspaceActions } from "./workspaceActions";
import type { Request } from "../../request";
import type { Grant } from "../../workspace";
import type { Metric } from "./types";
import StorageSettings from "./StorageSettings.vue";
import {
  newStorage,
  siteDay,
  slotLabel,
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
const target = ref(""),
  question = ref(""),
  selected = ref("");
const suggestion = ref<{ explanation: string; scenario: Scenario }>(),
  scenario = ref<Scenario>({});
const dirty = computed(
  () =>
    JSON.stringify(workspace.value?.profile) !== JSON.stringify(profile.value),
);
const format = (v: number) =>
  v.toLocaleString("zh-CN", { maximumFractionDigits: 3 });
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
  if (!target.value) target.value = siteDay(latest.utcOffsetMinutes, 1);
}
async function load() {
  const latest = await request<InsightWorkspace>("");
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
    const mode = kw > 0 ? "放电" : "充电";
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
    <summary>测点预测 · {{ metric.label }}</summary>
    <p v-if="error" role="alert">
      {{ error }} <button v-if="!workspace" @click="act(load)">重试</button>
    </p>
    <template v-if="profile && workspace">
      <button type="button" :disabled="busy" @click="act(load)">重新读取预测配置</button>
      <div v-if="conflict" role="status">
        草稿基于 v{{ profile.revision }}，当前配置 v{{ workspace.profile.revision }}。
        <details>
          <summary>对比配置</summary>
          <h4>当前配置</h4><pre>{{ JSON.stringify(workspace.profile, null, 2) }}</pre>
          <h4>我的草稿</h4><pre>{{ JSON.stringify(profile, null, 2) }}</pre>
        </details>
        <button :disabled="busy" @click="acceptProfile(workspace.profile)">放弃草稿，使用最新预测配置</button>
      </div>
      <form @submit.prevent="act(save)">
        <fieldset :disabled="busy || !grant.write">
          <legend>预测配置</legend>
          <div class="filterbar">
            <label
              >预测方法<select v-model="profile.provider">
                <option value="local">本地同类日预测</option>
                <option value="external" :disabled="!workspace.externalEnabled">
                  外部时序模型
                </option>
              </select></label
            >
            <label
              >时段长度<select v-model.number="profile.intervalMinutes">
                <option v-for="n in [15, 30, 60]" :key="n" :value="n">
                  {{ n }} 分钟
                </option>
              </select></label
            >
            <label
              >站点 UTC 偏移（分钟）<input
                v-model.number="profile.utcOffsetMinutes"
                type="number"
                min="-720"
                max="840"
                required
            /></label>
            <label v-if="metric.unit === 'kW'"
              ><input
                type="checkbox"
                :checked="!!profile.storage"
                @change="
                  profile.storage = profile.storage ? undefined : newStorage()
                "
              />
              启用储能计划</label
            >
          </div>
          <StorageSettings v-if="profile.storage" v-model="profile.storage" />
          <button v-if="grant.write" :disabled="conflict || (!dirty && !!profile.revision)">
            保存配置
          </button>
        </fieldset>
      </form>
      <form
        v-if="profile.revision && grant.write"
        class="filterbar lookup"
        @submit.prevent="act(generate)"
      >
        <label
          >站点目标日期<input
            type="date"
            v-model="target"
            :max="siteDay(profile.utcOffsetMinutes, 1)"
            required
        /></label>
        <template v-if="profile.storage">
          <label
            >备用电量覆盖 (%)<input
              type="number"
              min="0"
              :max="profile.storage.initialPct"
              step="any"
              :value="scenario.reservePct"
              placeholder="沿用配置"
              @input="
                scenario.reservePct =
                  ($event.target as HTMLInputElement).value === ''
                    ? undefined
                    : Number(($event.target as HTMLInputElement).value)
              "
          /></label>
          <label
            >停产后负荷按零估算<select v-model="scenario.shutdownHour">
              <option :value="undefined">全天正常运行</option>
              <option v-for="h in 24" :key="h" :value="h - 1">
                {{ h - 1 }} 时起
              </option>
            </select></label
          > </template
        ><button class="primary" :disabled="busy || dirty">
          生成{{ profile.storage ? "储能建议" : "预测" }}
        </button>
      </form>
      <label v-if="workspace.recent.length"
        >最近记录
        <select v-model="selected" :disabled="busy" @change="act(openRun)">
          <option value="">选择记录</option>
          <option v-for="r in workspace.recent" :key="r.id" :value="r.id">
            {{ r.date }} · {{ new Date(r.createdAt).toLocaleString() }}
          </option>
        </select></label
      >
      <template v-if="result">
        <h3>{{ result.summary.date }} · {{ metric.label }}预测</h3>
        <p class="muted">
          {{ result.model }} · {{ result.profile.intervalMinutes }} 分钟 · 配置
          v{{ result.profile.revision }} · {{ result.unit }}
        </p>
        <p v-if="result.profile.storage">
          相对固定峰谷计划预计增益
          <strong>¥{{ format(result.estimatedGain) }}</strong>
        </p>
        <div v-if="result.profile.storage" class="plan-windows">
          <span v-for="span in windows" :key="span.start"
            ><b>{{ span.mode }}</b>
            {{ slotLabel(span.start, result.profile.intervalMinutes) }}–{{
              slotLabel(span.end, result.profile.intervalMinutes)
            }}
            · {{ format(span.energy) }} kWh</span
          >
          <span v-if="!windows.length">建议全天待机</span>
        </div>
        <div class="legend">
          <span>预测</span><span>{{ review ? "实测" : "基线预测" }}</span>
        </div>
        <svg
          viewBox="0 0 720 136"
          class="curve"
          role="img"
          :aria-label="metric.label + '预测对比曲线'"
        >
          <polyline
            v-for="(points, i) in paths"
            :key="i"
            :points="points"
            :class="{ comparison: i === 1 }"
          />
        </svg>
        <div class="axis">
          <span>00:00</span><span>12:00</span><span>24:00</span>
        </div>
        <button
          :disabled="busy || Date.now() < Date.parse(result.start) + 86400000"
          @click="act(evaluate)"
        >
          按目标日实测复盘
        </button>
        <p v-if="review">
          平均绝对误差 {{ format(review.mae) }} {{ result.unit }}，基线
          {{ format(review.baselineMae) }} {{ result.unit
          }}<template v-if="result.profile.storage">
            · 计划电费 ¥{{ format(review.planCost) }}，固定峰谷 ¥{{
              format(review.fixedCost)
            }}，节省 ¥{{ format(review.fixedCost - review.planCost) }}</template
          >
        </p>
        <details>
          <summary>分时预测与计划</summary>
          <div class="scroll">
            <table>
              <thead>
                <tr>
                  <th>当地时间</th>
                  <th>预测 {{ result.unit }}</th>
                  <th>基线</th>
                  <th v-if="review">实测</th>
                  <template v-if="result.profile.storage"
                    ><th>建议 kW（正放负充）</th>
                    <th>固定计划 kW</th>
                    <th>期末电量 %</th></template
                  >
                </tr>
              </thead>
              <tbody>
                <tr v-for="(v, i) in result.forecast" :key="i">
                  <td>{{ slotLabel(i, result.profile.intervalMinutes) }}</td>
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
            >询问 AI 助手<input
              v-model="question"
              maxlength="500"
              required
              placeholder="解释这份预测或建议" /></label
          ><button :disabled="busy">提问</button>
        </form>
        <div v-if="suggestion">
          <p>{{ suggestion.explanation }}</p>
          <template
            v-if="
              suggestion.scenario.reservePct !== undefined ||
              suggestion.scenario.shutdownHour !== undefined
            "
            ><p>
              建议调整：<span
                v-if="suggestion.scenario.reservePct !== undefined"
                >备用电量 {{ suggestion.scenario.reservePct }}% </span
              ><span v-if="suggestion.scenario.shutdownHour !== undefined"
                >从 {{ suggestion.scenario.shutdownHour }} 时起停产</span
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
              按建议重新计算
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
