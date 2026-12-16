<script setup lang="ts">
import { tr } from "../../i18n.ts";
import { computed, ref, watch } from "vue";
import type { AccessProfile, RegisterMapping } from "./accessProfile";

const props = defineProps<{
  profile: AccessProfile;
  metrics?: { key: string; label: string; unit: string }[];
  editable: boolean;
  busy: boolean;
}>();
const emit = defineEmits<{ save: [profile: AccessProfile]; reload: [] }>();
const protocol = ref<AccessProfile["protocol"]>("mqtt");
const unit = ref(1);
const registers = ref<RegisterMapping[]>([]);
const dirty = ref(false);
const draftRevision = ref(props.profile.revision);
function reset(profile: AccessProfile) {
  dirty.value = false;
  draftRevision.value = profile.revision;
  protocol.value = profile.protocol;
  unit.value = profile.unitId || 1;
  registers.value = (profile.registers ?? []).map(register => ({ ...register }));
}
watch(() => props.profile, profile => {
  const matches = profile.protocol === protocol.value && (profile.protocol === "mqtt" ||
    profile.unitId === unit.value && profile.registers?.length === registers.value.length &&
    profile.registers.every((r, i) => {
      const draft = registers.value[i];
      return r.metric === draft.metric && r.address === draft.address && r.scale === draft.scale &&
        r.encoding === draft.encoding && r.table === draft.table;
    }));
  if (!dirty.value || matches) reset(profile);
}, { immediate: true });
function reload() {
  if (!globalThis.confirm(tr('放弃当前编辑并读取已保存的配置？'))) return;
  reset(props.profile);
  emit("reload");
}
const available = computed(() => (props.metrics ?? []).filter(m => !registers.value.some(r => r.metric === m.key)));
function addRegister() {
  const metric = available.value[0]?.key;
  if (metric || !props.metrics) registers.value.push({ metric: metric ?? "", table: "holding", address: 0, encoding: "uint16", scale: 1 });
}
function selectProtocol() {
  if (protocol.value === "modbus-tcp" && !registers.value.length) addRegister();
}
function save() {
  const profile: AccessProfile = { revision: draftRevision.value, productId: props.profile.productId, protocol: protocol.value };
  if (protocol.value === "modbus-tcp") Object.assign(profile, { unitId: unit.value, registers: registers.value });
  emit("save", profile);
}
</script>

<template>
  <h3>{{ tr('设备接入') }}</h3>
  <form @input="dirty = true" @change="dirty = true" class="access-profile" @submit.prevent="save">
    <fieldset :disabled="!editable || busy">
      <div class="filterbar lookup">
        <label>{{ tr('现场协议') }}
          <select v-model="protocol" @change="selectProtocol">
            <option value="mqtt">MQTT</option>
            <option  value="modbus-tcp">{{ tr('Modbus TCP · 只读采集') }}</option>
          </select>
        </label>
        <label v-if="protocol === 'modbus-tcp'">{{ tr('单元 ID') }}<input v-model.number="unit" type="number" min="1" max="247" required></label>
      </div>
      <template v-if="protocol === 'modbus-tcp'">
        <div v-for="(row, i) in registers" :key="i" class="filterbar lookup">
          <label>{{ tr('测点') }}<input v-if="!metrics" v-model.trim="row.metric" maxlength="64" required><select v-else v-model="row.metric"><option v-for="metric in metrics" :key="metric.key" :value="metric.key"
            :disabled="row.metric !== metric.key && registers.some(r => r.metric === metric.key)">{{ metric.label }} ({{ metric.unit }})</option></select></label>
          <label>{{ tr('寄存器') }}<select v-model="row.table"><option value="holding">{{ tr('保持寄存器') }}</option><option value="input">{{ tr('输入寄存器') }}</option></select></label>
          <label>{{ tr('地址（从 0 起）') }}<input v-model.number="row.address" type="number" min="0" max="65535" required></label>
          <label>{{ tr('编码') }}<select v-model="row.encoding"><option>uint16</option><option>int16</option></select></label>
          <label>{{ tr('倍率') }}<input v-model.number="row.scale" type="number" step="any" required></label>
          <button v-if="editable" type="button" @click="dirty = true; registers.splice(i, 1)">{{ tr('移除') }}</button>
        </div>
        <button v-if="editable && registers.length < 64 && (!metrics || available.length)" type="button" @click="dirty = true; addRegister()">{{ tr('添加测点') }}</button>
      </template>
      <button v-if="editable" :disabled="protocol === 'modbus-tcp' && (!registers.length || registers.some(r => !r.scale))">{{ tr('保存接入配置') }}</button>
      <button v-if="dirty" type="button" @click="reload">{{ tr('重新读取配置') }}</button>
    </fieldset>
  </form>
</template>

<style scoped>
fieldset { border: 0; margin: 0; padding: 0; min-width: 0; }
.access-profile .filterbar { flex-wrap: wrap; }
.access-profile input[type=number] { width: 8rem; }
</style>
