<script setup lang="ts">
import { stamp } from "../../workspace";
import { ref } from "vue";
import { tr } from "../../i18n.ts";
import { forget as clearAttempt, type Attempt, type Journal } from "./submission";
const props = defineProps<{ entries: Attempt[]; journal: Journal; busy: boolean }>();
defineEmits<{ inspect: [item: Attempt] }>();
const error = ref("");
function forget(item: Attempt) {
  if (!confirm(tr("已核对原操作结果？清除后再次提交可能创建新记录。"))) return;
  try {
    clearAttempt(props.journal, item);
    error.value = "";
  } catch (e) { error.value = String(e); }
}
</script>
<template>
  <p v-if="journal.cleanupWarning && !busy" role="alert">{{ tr("操作已成功，但未能清除本地请求标识。请核对操作记录，无需重新提交。") }}</p>
  <details v-if="entries.length && !busy" :open="journal.cleanupWarning">
    <summary>{{ tr("待核对的提交") }} ({{ entries.length }})</summary>
    <p v-if="error" role="alert">{{ error }}</p>
    <div v-for="item in entries" :key="item.hash" class="actions">
      <strong v-if="item.confirmed">{{ tr("提交已成功") }}</strong>
      <code>{{ item.id }}{{ item.version ? ' v' + item.version : '' }}</code>
      {{ stamp(item.created) }}
      <button type="button" @click="$emit('inspect', item)">{{ tr("查询原结果") }}</button>
      <button type="button" @click="forget(item)">{{ tr("已核对，清除标识") }}</button>
    </div>
  </details>
</template>
