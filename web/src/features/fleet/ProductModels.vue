<script setup lang="ts">
import { computed, ref } from "vue";
import type { Metric, Model } from "./types";

const props = defineProps<{ models: Model[]; editable: boolean; busy: boolean }>();
const emit = defineEmits<{ publish: [model: Model] }>();

const productId = ref("");
const label = ref("");
const measurements = ref<Metric[]>([newMeasurement()]);
const latest = computed(() =>
  props.models.find((model) => model.id === productId.value.trim()),
);

function newMeasurement(): Metric {
  return { key: "", label: "", unit: "", min: 0, max: 100 };
}

function loadDraft(model: Model) {
  productId.value = model.id;
  label.value = model.label;
  measurements.value = model.metrics.map((metric) => ({ ...metric }));
}

function publish() {
  emit("publish", {
    id: productId.value.trim(),
    label: label.value.trim(),
    version: (latest.value?.version ?? 0) + 1,
    metrics: measurements.value,
  });
}
</script>

<template>
  <section class="grid">
    <h2 class="padded">已发布物模型</h2>
    <table>
      <thead><tr><th>产品</th><th>版本</th><th>测点</th><th v-if="editable">操作</th></tr></thead>
      <tbody>
        <tr v-for="model in models" :key="model.id + '@' + model.version">
          <td>{{ model.label }} · {{ model.id }}</td>
          <td>{{ model.version }}</td>
          <td>{{ model.metrics.map((metric) => metric.label).join("、") }}</td>
          <td v-if="editable"><button type="button" :disabled="busy" @click="loadDraft(model)">载入定义</button></td>
        </tr>
      </tbody>
    </table>
  </section>
  <form v-if="editable" class="model-editor" @submit.prevent="publish">
    <h2>发布物模型</h2>
    <div class="model-fields">
      <label>产品 ID<input v-model="productId" pattern="[A-Za-z0-9][A-Za-z0-9._-]{0,63}" required></label>
      <label>产品名称<input v-model="label" required maxlength="96"></label>
    </div>
    <p class="muted">新设备使用最新版本。内置定义可载入后以新的产品 ID 发布。</p>
    <fieldset v-for="(metric, index) in measurements" :key="index" class="model-fields measurement-fields">
      <legend>测点 {{ index + 1 }}</legend>
      <label>键名<input v-model.trim="metric.key" required maxlength="64"></label>
      <label>名称<input v-model.trim="metric.label" required maxlength="96"></label>
      <label>单位<input v-model.trim="metric.unit" maxlength="24"></label>
      <label>最小值<input v-model.number="metric.min" type="number" required step="any"></label>
      <label>最大值<input v-model.number="metric.max" type="number" required step="any" :min="metric.min"></label>
      <button type="button" :disabled="busy || measurements.length === 1" @click="measurements.splice(index, 1)">移除测点</button>
    </fieldset>
    <div class="model-actions">
      <button type="button" :disabled="busy || measurements.length >= 32" @click="measurements.push(newMeasurement())">添加测点</button>
      <button class="primary" :disabled="busy">发布版本 {{ (latest?.version ?? 0) + 1 }}</button>
    </div>
  </form>
</template>

<style scoped>
.model-editor { margin-top: 20px; }
fieldset {
  border: 1px solid var(--line);
  border-radius: 10px;
  margin: 12px 0;
  padding: 12px;
}
.model-fields {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 125px), 1fr));
  gap: 10px;
  align-items: end;
}
.model-fields input { display: block; width: 100%; margin-top: 4px; }
.model-actions { display: flex; flex-wrap: wrap; gap: 8px; }
.measurement-fields button { justify-self: start; }
</style>
