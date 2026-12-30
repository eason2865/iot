<script setup lang="ts">
import { tr } from "../../i18n.ts";
import { autoUpdate, computePosition, flip, offset, shift, size } from "@floating-ui/dom";
import { GitCompareArrows, KeyRound, Mail } from "@lucide/vue";
import { onBeforeUnmount, ref, useId } from "vue";
import { permissions, roles, type AccessChanges } from "../../access";

defineProps<{ changes: AccessChanges }>();
const id = useId();
const trigger = ref<HTMLButtonElement>(), panel = ref<HTMLElement>();
const open = ref(false);
let pinned = false;
let closeTimer: ReturnType<typeof setTimeout> | undefined;
let stopPositioning: (() => void) | undefined;

function position() {
  const anchor = trigger.value, card = panel.value;
  if (!anchor || !card) return;
  void computePosition(anchor, card, {
    placement: "bottom-start",
    strategy: "fixed",
    middleware: [
      offset(6), flip({ padding: 10 }), shift({ padding: 10 }),
      size({ padding: 10, apply({ availableHeight }) {
        card.style.maxHeight = Math.max(0, availableHeight) + "px";
      } }),
    ],
  }).then(({ x, y }) => Object.assign(card.style, { left: x + "px", top: y + "px" }));
}

function cancelClose() {
  clearTimeout(closeTimer);
}
function show() {
  cancelClose();
  panel.value?.showPopover();
}
function dismiss() {
  cancelClose();
  panel.value?.hidePopover();
}
function leave() {
  if (!pinned && !trigger.value?.matches(":focus-visible") && !panel.value?.matches(":focus-within")) {
    cancelClose();
    closeTimer = setTimeout(dismiss, 180);
  }
}
function togglePin() {
  if (pinned) dismiss();
  else {
    show();
    pinned = true;
  }
}
function onToggle(event: ToggleEvent) {
  open.value = event.newState === "open";
  stopPositioning?.();
  stopPositioning = undefined;
  if (open.value && trigger.value && panel.value) {
    stopPositioning = autoUpdate(trigger.value, panel.value, position);
  } else {
    pinned = false;
    cancelClose();
  }
}
function onFocusOut(event: FocusEvent) {
  if (event.relatedTarget !== trigger.value && !panel.value?.contains(event.relatedTarget as Node | null)) dismiss();
}
onBeforeUnmount(() => {
  cancelClose();
  stopPositioning?.();
});
</script>

<template>
  <button ref="trigger" class="change-trigger" type="button" :aria-controls="id"
    :aria-expanded="open" @pointerenter="$event.pointerType === 'mouse' && show()"
    @pointerleave="leave" @focus="trigger?.matches(':focus-visible') && show()"
    @focusout="onFocusOut" @click="togglePin">
    <GitCompareArrows aria-hidden="true" />{{ tr('授权变化') }}
  </button>
  <section :id="id" ref="panel" popover="auto" class="change-card" :aria-label="tr('授权变化')" tabindex="0"
    @toggle="onToggle" @pointerenter="cancelClose" @pointerleave="leave" @focusout="onFocusOut">
    <div v-for="(access, label) in { 变更前: changes.before, 变更后: changes.after }" :key="label" class="change-state">
      <strong>{{ tr(label) }}</strong>
      <div v-if="access">
        <p>{{ access.disabled ? tr('停用') : tr('启用') }} · {{ roles(access) }}</p>
        <p v-for="(grant, tenant) in access.tenants" :key="tenant">
          <b>{{ tenant }}</b> · {{ permissions(grant) }}
        </p>
      </div>
      <p v-else>{{ tr('账号尚未开通') }}</p>
    </div>
    <footer v-if="changes.keyChanged"><KeyRound aria-hidden="true" />{{ tr('已设置新的个人访问密钥') }}</footer>
    <footer v-if="changes.emailChanged"><Mail aria-hidden="true" />{{ tr('邮箱已变更') }}</footer>
  </section>
</template>

<style scoped>
.change-trigger {
  display: flex;
  align-items: center;
  gap: 5px;
  margin-top: 3px;
  padding: 4px 6px;
  border: 0;
  background: transparent;
  color: var(--muted);
  font-size: 12px;
  white-space: nowrap;
}
.change-trigger:hover, .change-trigger[aria-expanded="true"] { background: var(--accent-wash); color: var(--accent); }
.change-trigger svg:first-child { width: 14px; height: 14px; margin: 0; }
.change-card {
  box-sizing: border-box;
  position: fixed;
  inset: 0 auto auto 0;
  margin: 0;
  padding: 0;
  width: min(370px, calc(100vw - 20px));
  overflow: auto;
  overscroll-behavior: contain;
  overflow-wrap: anywhere;
  border: 1px solid var(--line);
  border-radius: 12px;
  background: var(--raised);
  color: var(--ink);
  box-shadow: 0 8px 28px #0006;
  font-size: 13px;
  line-height: 1.55;
}
.change-state { display: grid; grid-template-columns: auto 1fr; align-items: baseline; gap: 14px; margin: 0 16px; padding: 12px 0; }
.change-state + .change-state { border-top: 1px solid var(--border); }
.change-state strong { color: var(--soft); font-size: 12px; }
.change-state p { margin: 0; }
.change-state p + p { margin-top: 5px; }
.change-card footer { display: flex; align-items: center; gap: 7px; background: var(--raised); padding: 9px 16px; color: var(--soft); font-size: 12px; }
.change-card footer svg { width: 14px; height: 14px; flex: none; }
@media (pointer: coarse) { .change-trigger { min-height: 40px; } }
</style>
