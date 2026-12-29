<script setup lang="ts">
import { revealDetail } from "../../compactScreen";
import RecordTable from "../../RecordTable.vue";
import { tr } from "../../i18n.ts";
import { ref, toRaw, watch } from "vue";
import type { Metric, Model, ModelCommand, ModelSummary } from "./types";

const props = defineProps<{ models: ModelSummary[]; more: boolean; detail?: Model; editable: boolean; busy: boolean }>();
const emit = defineEmits<{ publish: [model: Omit<Model, "version">]; more: []; inspect: [model: ModelSummary] }>();

const definition = ref<HTMLElement>();
watch(() => props.detail, model => {
  if (model) void revealDetail(definition);
});

const commands = ref<ModelCommand[]>([]);
const supportsOta = ref(false);
const productId = ref("");
const label = ref("");
const measurements = ref<Metric[]>([newMeasurement()]);
function newMeasurement(): Metric {
  return { key: "", label: "", unit: "", min: 0, max: 100 };
}

function loadDraft(model: Model) {
  commands.value = (model.commands ?? []).map(cmd => ({
    name: cmd.name, parameters: cmd.parameters?.map(p => ({
      ...p, min: p.min ?? 0, max: p.max ?? 0, choices: p.choices?.slice(),
    })),
  }));
  supportsOta.value = !!model.supportsOta;
  productId.value = model.id;
  label.value = model.label;
  measurements.value = model.metrics.map((metric) => ({ ...metric }));
}

function publish() {
  emit("publish", {
    id: productId.value.trim(),
    label: label.value.trim(),
    supportsOta: supportsOta.value,
    metrics: structuredClone(toRaw(measurements.value)),
    commands: structuredClone(toRaw(commands.value)),
  });
}
</script>

<template>
  <section class="grid">
    <h2 class="padded">{{ tr('已发布物模型') }}</h2>
    <RecordTable>
      <thead><tr><th>{{ tr('产品') }}</th><th>{{ tr('版本') }}</th><th>{{ tr('测点') }}</th><th>{{ tr('OTA 固件升级') }}</th><th>{{ tr('定义') }}</th></tr></thead>
      <tbody>
        <tr v-for="model in models" :key="model.id + '@' + model.version">
          <td>{{ model.label }} · {{ model.id }}</td>
          <td>{{ model.version }}</td>
          <td>{{ Object.values(model.metricLabels).join("、") }}</td>
          <td>{{ model.supportsOta ? tr('支持 OTA') : "—" }}</td>
          <td><button type="button" :disabled="busy" @click="emit('inspect', model)">{{ tr('查看定义') }}</button></td>
        </tr>
      </tbody>
    </RecordTable>
    <button v-if="more" :disabled="busy" @click="emit('more')">{{ tr('加载更多模型') }}</button>
  </section>
  <section v-if="detail" ref="definition" tabindex="-1">
    <h2>{{ detail.label }} · v{{ detail.version }}</h2>
    <p>{{ tr('测点：') }}{{ detail.metrics.map(m => m.label).join("、") }}</p>
    <p>{{ tr('指令：') }}{{ detail.commands?.map(c => c.name).join("、") || "—" }}</p>
    <button v-if="editable" :disabled="busy" @click="loadDraft(detail)">{{ tr('载入定义') }}</button>
  </section>
  <form v-if="editable" class="model-editor" @submit.prevent="publish">
    <h2>{{ tr('发布物模型') }}</h2>
    <fieldset :disabled="busy" style="display: contents">
    <div class="model-fields">
      <label>{{ tr('产品 ID') }}<input v-model="productId" pattern="[A-Za-z0-9][A-Za-z0-9._\-]{0,63}" required></label>
      <label>{{ tr('产品名称') }}<input v-model="label" required maxlength="96"></label>
    </div>
    <label><input v-model="supportsOta" type="checkbox"> {{ tr('支持 OTA 固件升级') }}</label>
    <p class="muted">{{ tr('新设备使用最新版本。内置定义可载入后以新的产品 ID 发布。') }}</p>
    <fieldset v-for="(metric, index) in measurements" :key="index" class="model-fields measurement-fields">
      <legend>{{ tr('测点') }} {{ index + 1 }}</legend>
      <label>{{ tr('键名') }}<input v-model.trim="metric.key" required maxlength="64"></label>
      <label>{{ tr('名称') }}<input v-model.trim="metric.label" required maxlength="96"></label>
      <label>{{ tr('单位') }}<input v-model.trim="metric.unit" maxlength="24"></label>
      <label>{{ tr('最小值') }}<input v-model.number="metric.min" type="number" required step="any"></label>
      <label>{{ tr('最大值') }}<input v-model.number="metric.max" type="number" required step="any" :min="metric.min"></label>
      <button type="button" :disabled="busy || measurements.length === 1" @click="measurements.splice(index, 1)">{{ tr('移除测点') }}</button>
    </fieldset>
    <fieldset v-for="(cmd, ci) in commands" :key="ci">
      <legend>{{ tr('设备指令') }} {{ ci + 1 }}</legend>
      <label>{{ tr('指令名称') }}<input v-model.trim="cmd.name" pattern="[a-zA-Z][a-zA-Z0-9_\-]{0,47}" required></label>
      <div v-for="(param, pi) in cmd.parameters" :key="pi" class="model-fields">
        <label>{{ tr('参数名') }}<input v-model.trim="param.key" required maxlength="48"></label>
        <label>{{ tr('类型') }}<select :value="param.choices ? 'enum' : 'int'" @change="Object.assign(param, {choices: ($event.target as HTMLSelectElement).value === 'enum' ? [''] : undefined, min: 0, max: 0})"><option value="int">{{ tr('整数') }}</option><option value="enum">{{ tr('枚举') }}</option></select></label>
        <label v-if="param.choices">{{ tr('选项（逗号分隔）') }}<input required :value="param.choices.join(',')" @input="param.choices = ($event.target as HTMLInputElement).value.split(',').map(s => s.trim())"></label>
        <template v-else><label>{{ tr('最小值') }}<input v-model.number="param.min" type="number" required></label><label>{{ tr('最大值') }}<input v-model.number="param.max" type="number" required :min="param.min"></label></template>
        <button type="button" @click="cmd.parameters?.splice(pi, 1)">{{ tr('移除参数') }}</button>
      </div>
      <div class="model-actions"><button type="button" :disabled="(cmd.parameters?.length ?? 0) >= 16" @click="(cmd.parameters ??= []).push({key: '', min: 0, max: 100})">{{ tr('添加参数') }}</button>
      <button type="button" @click="commands.splice(ci, 1)">{{ tr('移除指令') }}</button></div>
    </fieldset>
    <div class="model-actions">
      <button type="button" :disabled="busy || commands.length >= 32" @click="commands.push({name: '', parameters: []})">{{ tr('添加设备指令') }}</button>
      <button type="button" :disabled="busy || measurements.length >= 32" @click="measurements.push(newMeasurement())">{{ tr('添加测点') }}</button>
      <button class="primary" :disabled="busy">{{ tr('发布下一版本') }}</button>
    </div>
    </fieldset>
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
