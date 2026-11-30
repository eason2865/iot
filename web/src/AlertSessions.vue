<script setup lang="ts">
import RecordButton from "./RecordButton.vue";
import { MessageSquare } from "@lucide/vue";
import { computed, nextTick, ref } from "vue";

export type AlertRecord = {
  id: string;
  title: string;
  service: string;
  stage?: string;
  at: string;
  status: string;
  report: string;
};
type Message = { role: "user" | "assistant"; content: string };
const props = defineProps<{
  alerts: AlertRecord[];
  answer: (id: string, messages: Message[]) => Promise<{ answer: string }>;
}>();
const query = ref(""),
  state = ref("");
const visible = computed(() =>
  props.alerts.filter(
    (a) =>
      (!state.value || a.status === state.value) &&
      [a.title, a.service, a.stage].some((x) =>
        x?.toLowerCase().includes(query.value.trim().toLowerCase()),
      ),
  ),
);
const dialog = ref<HTMLDialogElement>();
const selected = ref<AlertRecord>();
const turns = ref<Message[]>([]);
const question = ref("");
const error = ref("");
const sending = ref(false);
const transcript = ref<HTMLElement>();
let generation = 0;
async function open(item: AlertRecord) {
  generation++;
  selected.value = item;
  turns.value = [];
  question.value = "";
  error.value = "";
  sending.value = false;
  await nextTick();
  dialog.value?.showModal();
}
async function ask() {
  if (!selected.value || sending.value || !question.value.trim()) return;
  const version = generation;
  const message: Message = { role: "user", content: question.value.trim() };
  sending.value = true;
  error.value = "";
  try {
    const result = await props.answer(selected.value.id, [
      ...turns.value.slice(-8),
      message,
    ]);
    if (generation !== version) return;
    turns.value.push(message, { role: "assistant", content: result.answer });
    question.value = "";
    await nextTick();
    transcript.value?.lastElementChild?.scrollIntoView({ block: "nearest" });
  } catch (e) {
    if (version === generation)
      error.value = e instanceof Error ? e.message : "追问失败";
  } finally {
    if (version === generation) sending.value = false;
  }
}
</script>

<template>
  <div class="filterbar lookup">
    <label
      >搜索告警<input
        type="search"
        v-model="query"
        placeholder="告警、服务或阶段" /></label
    ><label
      >事件状态<select v-model="state">
        <option value="">全部状态</option>
        <option value="firing">触发</option>
        <option value="resolved">恢复</option>
      </select></label
    >
  </div>
  <section class="grid">
    <table v-if="visible.length">
      <thead>
        <tr>
          <th>告警</th>
          <th>服务</th>
          <th>事件时间</th>
          <th>状态</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in visible" :key="item.id">
          <td>
            <RecordButton aria-haspopup="dialog" @click="open(item)"
              ><template #icon><MessageSquare /></template
              >{{ item.title }}</RecordButton
            >
          </td>
          <td>{{ item.service }}</td>
          <td>
            {{ new Date(item.at).toLocaleString("zh-CN", { hour12: false }) }}
          </td>
          <td>{{ item.status === "resolved" ? "恢复" : "触发" }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="empty">
      {{ alerts.length ? "没有匹配的告警" : "暂无平台告警" }}
    </p>
  </section>
  <dialog
    ref="dialog"
    aria-labelledby="alert-title"
    @close="
      generation++;
      selected = undefined;
    "
  >
    <template v-if="selected">
      <div class="heading">
        <h2 id="alert-title">{{ selected.title }}</h2>
        <button @click="dialog?.close()">关闭</button>
      </div>
      <p>
        {{ selected.service
        }}<span v-if="selected.stage"> / {{ selected.stage }}</span>
      </p>
      <pre>{{
        selected.report.split("\n模型建议（待核实）：")[0] ||
        "正在取证，请稍后刷新告警列表。"
      }}</pre>
      <details v-if="selected.report.includes('\n模型建议（待核实）：')">
        <summary>模型初步建议（待核实）</summary>
        <p>{{ selected.report.split("\n模型建议（待核实）：")[1] }}</p>
      </details>
      <section ref="transcript" aria-live="polite">
        <div v-for="(turn, index) in turns" :key="index">
          <strong>{{ turn.role === "user" ? "你" : "运维助手" }}</strong>
          <p>{{ turn.content }}</p>
        </div>
      </section>
      <form @submit.prevent="ask">
        <label for="alert-question">就这条告警追问</label>
        <textarea
          id="alert-question"
          v-model="question"
          rows="2"
          maxlength="600"
          :disabled="sending || !selected.report"
          required
        ></textarea>
        <p v-if="error" class="error" role="alert">{{ error }}</p>
        <button
          class="primary"
          :disabled="sending || !question.trim() || !selected.report"
        >
          {{ sending ? "正在分析…" : "发送" }}
        </button>
      </form>
    </template>
  </dialog>
</template>

<style scoped>
dialog {
  width: min(680px, 94vw);
  max-height: 86dvh;
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 24px;
  color: inherit;
  background: var(--panel);
}
dialog::backdrop {
  background: var(--veil);
}
dialog .heading {
  margin: 0;
}
dialog h2 {
  margin: 0;
}
dialog pre,
dialog p {
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
dialog pre {
  font: inherit;
  padding: 14px;
  background: var(--raised);
  border-radius: 6px;
}
dialog form,
dialog section:not(:empty) {
  margin-top: 18px;
  border-top: 1px solid var(--border);
  padding-top: 14px;
}
dialog textarea {
  display: block;
  width: 100%;
  margin: 6px 0 10px;
}
dialog summary {
  cursor: pointer;
}
</style>
