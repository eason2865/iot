<script setup lang="ts">
import { nextTick } from "vue";
import { ArrowUpRight, Network, ShieldCheck, UserRound } from "@lucide/vue";
import DisplayControls from "./DisplayControls.vue";
import { tr } from "./i18n";

const props = defineProps<{ busy: boolean; initializing: boolean; error: string; oidcEnabled: boolean }>();
const mode = defineModel<"local" | "oidc">("mode", { required: true });
const name = defineModel<string>("name", { required: true });
const accessKey = defineModel<string>("accessKey", { required: true });
const emit = defineEmits<{ submit: [] }>();
const tabs = [
  { id: "local", label: tr("账号登录"), icon: UserRound },
  { id: "oidc", label: tr("统一登录"), icon: ShieldCheck },
] as const;

function navigate(event: KeyboardEvent) {
  if (props.busy) return;
  if (event.key === "Home") mode.value = "local";
  else if (event.key === "End") mode.value = "oidc";
  else if (event.key === "ArrowLeft" || event.key === "ArrowRight")
    mode.value = mode.value === "local" ? "oidc" : "local";
  else return;
  event.preventDefault();
  void nextTick(() => document.getElementById("login-" + mode.value)?.focus());
}
</script>

<template>
  <div class="login">
    <div class="loginCard">
      <div class="login-toolbar">
        <div class="mark"><Network /></div>
        <DisplayControls />
      </div>
      <h1>{{ tr("设备运维控制台") }}</h1>
      <div class="methods" role="tablist" :aria-label="tr('登录方式')" @keydown="navigate">
        <button v-for="tab in tabs" :id="'login-' + tab.id" :key="tab.id" role="tab"
          :aria-controls="'panel-' + tab.id" :aria-selected="mode === tab.id"
          :tabindex="mode === tab.id ? 0 : -1" :disabled="busy" @click="mode = tab.id">
          <component :is="tab.icon" aria-hidden="true" />{{ tab.label }}
        </button>
      </div>
      <p v-if="initializing" role="status">{{ tr("正在检查登录状态…") }}</p>
      <p v-if="error" class="error" role="alert">{{ error }}</p>
      <form v-show="mode === 'local'" id="panel-local" role="tabpanel" aria-labelledby="login-local" @submit.prevent="emit('submit')">
        <label>{{ tr("人员账号") }}
          <input v-model.trim="name" required autocomplete="username" :autofocus="mode === 'local'" />
        </label>
        <label>{{ tr("个人访问密钥") }}
          <input v-model="accessKey" required type="password" autocomplete="current-password" />
        </label>
        <button class="primary" :disabled="busy">{{ tr("登录") }}</button>
      </form>
      <div v-show="mode === 'oidc'" id="panel-oidc" role="tabpanel" aria-labelledby="login-oidc">
        <div class="identity"><ShieldCheck aria-hidden="true" />OIDC</div>
        <h2>{{ tr("使用组织账号登录") }}</h2>
        <template v-if="oidcEnabled">
          <p class="muted">{{ tr("将前往组织的身份验证页面，完成后自动返回控制台。") }}</p>
          <button class="primary" :disabled="busy || initializing" @click="emit('submit')">
            {{ busy ? tr("正在跳转…") : tr("前往统一登录") }} <ArrowUpRight aria-hidden="true" />
          </button>
        </template>
        <p v-else-if="!initializing" class="muted">{{ tr("此控制台尚未启用统一登录，请使用账号登录。") }}</p>
      </div>
    </div>
  </div>
</template>

<style scoped>
.methods {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  padding: 4px;
  background: var(--canvas);
  border: 1px solid var(--border);
  border-radius: 10px;
  margin-bottom: 20px;
}
.methods button {
  display: flex;
  justify-content: center;
  align-items: center;
  gap: 6px;
  padding-inline: 4px;
  color: var(--muted);
  background: transparent;
  border: 0;
  font-weight: 550;
}
.methods button[aria-selected="true"] {
  color: var(--accent);
  background: var(--accent-wash);
}
.methods svg { flex: none; }
.primary { width: 100%; min-height: 44px; font-weight: 600; }
#panel-oidc {
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  min-height: 210px;
  text-align: center;
  text-wrap: balance;
}
.identity {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--accent);
  font-weight: 650;
  letter-spacing: .06em;
  margin-bottom: 10px;
}
.identity svg { width: 22px; height: 22px; }
#panel-oidc p { margin: 10px 0 22px; }
.error { overflow-wrap: anywhere; }
@media (max-width: 375px) {
  .methods button { font-size: 13px; }
}
@media (max-width: 359px) {
  .methods svg { display: none; }
}
</style>
