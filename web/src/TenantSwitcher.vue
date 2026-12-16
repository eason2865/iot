<script setup lang="ts">
import { tr } from "./i18n.ts";
import { Check, ChevronDown, Search } from "@lucide/vue";
import { computed, nextTick, onMounted, onUnmounted, ref, useId, watch } from "vue";

const props = defineProps<{ current: string; tenants: string[] }>();
const emit = defineEmits<{ select: [tenant: string] }>();
const id = useId();
const root = ref<HTMLElement>();
const input = ref<HTMLInputElement>();
const open = ref(false);
const query = ref("");
const active = ref(0);
const matches = computed(() => {
  const term = query.value.trim().toLowerCase();
  return props.tenants.filter((tenant) => tenant.toLowerCase().includes(term));
});

function revealActive() {
  nextTick(() => {
    if (open.value)
      document.getElementById(optionId(active.value))?.scrollIntoView({ block: "nearest" });
  });
}
function optionId(index: number) {
  return id + "-option-" + index;
}
function show() {
  if (open.value) return;
  query.value = "";
  active.value = Math.max(0, props.tenants.indexOf(props.current));
  open.value = true;
  revealActive();
}
function close() {
  open.value = false;
  query.value = "";
}
function choose(value: string) {
  close();
  if (value !== props.current) emit("select", value);
  nextTick(() => {
    if (document.activeElement === input.value) input.value?.select();
  });
}
function keydown(event: KeyboardEvent) {
  if (event.isComposing || event.keyCode === 229) return;
  if (event.key === "Escape" && open.value) {
    event.preventDefault();
    close();
    nextTick(() => input.value?.select());
  } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
    event.preventDefault();
    if (!open.value) return show();
    const last = matches.value.length - 1;
    active.value = Math.max(0, Math.min(last, active.value + (event.key === "ArrowDown" ? 1 : -1)));
    revealActive();
  } else if (event.key === "Enter" && open.value) {
    event.preventDefault();
    const value = matches.value[active.value];
    if (value !== undefined) choose(value);
  }
}
const displayValue = computed({
  get: () => open.value ? query.value : props.current,
  set(value: string) {
    open.value = true;
    query.value = value;
    active.value = 0;
    revealActive();
  },
});
function outside(event: PointerEvent) {
  if (open.value && !root.value?.contains(event.target as Node)) close();
}
watch(() => props.current, close);
onMounted(() => document.addEventListener("pointerdown", outside));
onUnmounted(() => document.removeEventListener("pointerdown", outside));
</script>

<template>
  <div ref="root" class="tenant">
    <label :for="id">{{ tr('当前租户') }}</label>
    <div class="tenant-field">
      <input :id="id" ref="input" v-model="displayValue" role="combobox"
        aria-autocomplete="list" :aria-expanded="open" :aria-controls="id + '-list'"
        :aria-activedescendant="open && matches[active] !== undefined ? optionId(active) : undefined"
        :placeholder="tr('搜索租户 ID')" autocomplete="off" autocapitalize="none" :spellcheck="false"
        @focus="show" @click="show" @blur="close" @keydown="keydown" />
      <component :is="open ? Search : ChevronDown" aria-hidden="true" />
    </div>
    <div v-show="open" class="tenant-menu">
      <ul :id="id + '-list'" role="listbox" :aria-label="tr('已授权租户')">
        <li v-for="(value, index) in matches" :id="optionId(index)" :key="value"
          role="option" :aria-selected="value === current" :class="{ highlighted: index === active }"
          @mousedown.prevent @click="choose(value)">
          <span>{{ value }}</span><Check v-if="value === current" aria-hidden="true" />
        </li>
      </ul>
      <p v-if="!matches.length" role="status">{{ tr('没有匹配的租户') }}</p>
    </div>
  </div>
</template>

<style scoped>
.tenant { position: relative; }
.tenant-field { position: relative; margin-top: 6px; }
.tenant-field input {
  width: 100%;
  padding-right: 32px;
  border-color: var(--line);
  font-size: 14px;
  font-weight: 550;
  color: var(--ink);
}
.tenant-field > svg {
  position: absolute;
  right: 10px;
  top: 50%;
  transform: translateY(-50%);
  pointer-events: none;
  width: 15px;
  height: 15px;
}
.tenant-menu {
  position: absolute;
  z-index: 3;
  top: calc(100% + 5px);
  width: 100%;
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 4px;
  background: var(--raised);
  box-shadow: 0 6px 18px #0006;
}
.tenant-menu ul { list-style: none; padding: 0; margin: 0; max-height: min(230px, 32dvh); overflow-y: auto; }
.tenant-menu li { display: flex; align-items: center; justify-content: space-between; gap: 6px; padding: 8px; border-radius: 5px; cursor: pointer; font-size: 13px; color: var(--ink); overflow-wrap: anywhere; }
.tenant-menu li.highlighted, .tenant-menu li:hover { background: var(--accent-wash); }
.tenant-menu li svg { width: 15px; height: 15px; flex: none; color: var(--accent); }
.tenant-menu p { margin: 0; padding: 8px; }
</style>
