<script setup lang="ts">
import { tr,locale,switchLanguage } from "./i18n.ts";
import { computed, onMounted, onUnmounted, ref, watch } from "vue";
import {
  Activity,
  BellRing,
  Blocks,
  Users,
  ClipboardList,
  ChevronRight,
  Cpu,
  Layers3,
  LayoutDashboard,
  LogOut,
  Menu,
  Network,
  RefreshCw,
  Terminal,
  X,
} from "@lucide/vue";
import { createConsoleRequest } from "./request";
import OTAWorkspace from "./features/fleet/OTAWorkspace.vue";
import FleetWorkspace from "./features/fleet/FleetWorkspace.vue";
import DevicePage from "./features/devices/DevicePage.vue";
import CommandPage from "./features/commands/CommandPage.vue";
import OverviewPage from "./features/overview/OverviewPage.vue";
import OperationsPage from "./features/operations/OperationsPage.vue";
import TenantAccess from "./features/access/TenantAccess.vue";
import TenantSwitcher from "./TenantSwitcher.vue";
import PeopleManager from "./features/access/PeopleManager.vue";
import AuditEvents from "./features/access/AuditEvents.vue";
import { messageOf as msg, type Grant } from "./workspace";
type Session = {
  manageUsers: boolean;
  audit: boolean;
  grafanaURL?: string;
  platformAlerts: boolean;
  fleet?: boolean;
  otaUploadOrigin?: string;
  deviceAccess?: boolean;
  user: string;
  tenants: Record<string, Grant>;
};
const session = ref<Session>(),
  loginName = ref(""),
  loginKey = ref(""),
  error = ref(""),
  busy = ref(false);
const locationKey = ref(location.hash);
const fleetVisit = ref(0);
const fleetTab = computed(() => new URLSearchParams(locationKey.value.split("?")[1]).get("tab"));
const refreshKey = ref(0),
  menuOpen = ref(false);
const activePage = ref<{ refreshDisabled: boolean }>();
const path = computed(() => {
  try {
    return locationKey.value
      .slice(1)
      .split("?")[0]!
      .split("/")
      .filter(Boolean)
      .map(decodeURIComponent);
  } catch {
    return [];
  }
});
const tenant = computed(
  () => path.value[0] || Object.keys(session.value?.tenants || {})[0] || "",
);
const grant = computed(() => session.value?.tenants[tenant.value]);
const nav = [
  {
    key: "overview",
    label: tr('工作台总览'),
    icon: LayoutDashboard,
    group: tr('工作空间'),
  },
  { key: "devices", label: tr('设备管理'), icon: Cpu, group: tr('工作空间') },
  {
    key: "fleet",
    label: tr('设备工作台'),
    icon: Activity,
    group: tr('工作空间'),
    fleet: true,
  },
  { key: "commands", label: tr('命令中心'), icon: Terminal, group: tr('工作空间') },
  {
    key: "monitoring",
    label: tr('平台监控'),
    icon: Activity,
    group: tr('平台运维'),
    platform: true,
  },
  {
    key: "alerts",
    label: tr('AI 告警助手'),
    icon: BellRing,
    group: tr('平台运维'),
    platform: true,
  },
  {
    key: "audit",
    label: tr('操作审计'),
    icon: ClipboardList,
    group: tr('访问管理'),
    permission: "audit",
  },
  {
    key: "people",
    label: tr('人员与角色'),
    icon: Users,
    group: tr('访问管理'),
    permission: "manageUsers",
  },
  { key: "tenants", label: tr('租户与权限'), icon: Layers3, group: tr('访问管理') },
];
const visibleNav = computed(() =>
  nav.filter(
    (n) =>
      (!n.platform || session.value?.platformAlerts) &&
      (!n.fleet || session.value?.fleet) &&
      (!n.permission ||
        (n.permission === "audit"
          ? session.value?.audit
          : session.value?.manageUsers)),
  ),
);
const section = computed(
  () => nav.find((n) => n.key === path.value[1])?.key || "overview",
);
const id = computed(() => path.value[2] || "");
const rolloutId = computed(() => section.value === "fleet" && id.value === "ota" && path.value[3] === "jobs" ? path.value[4] || "" : "");
const commandView = computed(() => section.value === "commands" && !!id.value);
const title = computed(() =>
  commandView.value
    ? tr('命令详情')
    : rolloutId.value ? tr('OTA 固件升级')
    : section.value === "devices" && id.value
      ? tr('设备详情')
      : nav.find((n) => n.key === section.value)!.label,
);
const platformView = computed(() =>
  ["alerts", "monitoring"].includes(section.value),
);
const sub = computed(() => "/tenants/" + encodeURIComponent(tenant.value));
function go(t: string, s: string, item = "") {
  location.hash =
    "/" + [t, s, ...(item ? [item] : [])].map(encodeURIComponent).join("/");
}
// In-place selection preserves filters and alarm focus. History navigation
// starts a new workspace and cancels its predecessor.
function fleetNavigate(device: string, tab: string) {
  const hash = "#/" + [tenant.value, "fleet", ...(device ? [device] : [])]
    .map(encodeURIComponent).join("/") + (tab === "devices" ? "" : "?tab=" + tab);
  if (hash === location.hash) return;
  history.pushState(null, "", hash);
  locationKey.value = hash;
}
function hashChange() {
  fleetVisit.value++;
  locationKey.value = location.hash;
}
const api = createConsoleRequest(session);
async function authenticate() {
  busy.value = true;
  error.value = "";
  try {
    await api("/session", "POST", {
      user: loginName.value,
      key: loginKey.value,
    });
    loginKey.value = "";
    session.value = await api<Session>("/session");
    if (
      !session.value.tenants[tenant.value] ||
      !visibleNav.value.some((n) => n.key === section.value)
    )
      go(Object.keys(session.value.tenants)[0], "overview");
  } catch (e) {
    error.value = msg(e);
  } finally {
    busy.value = false;
  }
}
async function logout() {
  try {
    await api("/session", "DELETE");
    session.value = undefined;
    location.hash = "";
    error.value = "";
  } catch (e) {
    error.value = msg(e);
  }
}
onMounted(async () => {
  window.addEventListener("hashchange", hashChange);
  try {
    session.value = await api<Session>("/session");
  } catch (e) {
    if ((e as {status?: number}).status !== 401) error.value = msg(e);
  }
});
onUnmounted(() => window.removeEventListener("hashchange", hashChange));
watch([locationKey, session], () => {
  menuOpen.value = false;
  error.value = "";
});
const refreshingAccess = ref(false);
async function refreshPage() {
  if (section.value !== "tenants") {
    refreshKey.value++;
    return;
  }
  if (refreshingAccess.value) return;
  const previous = session.value;
  refreshingAccess.value = true;
  error.value = "";
  try {
    const updated = await api<Session>("/session");
    if (session.value === previous) session.value = updated;
  } catch (e) {
    if (session.value === previous) error.value = msg(e);
  } finally {
    refreshingAccess.value = false;
  }
}
function navigate(section: string, id?: string) {
  go(tenant.value, section, id);
}
const pageKey = computed(() =>
  JSON.stringify([session.value?.user, tenant.value, section.value, id.value, rolloutId.value]),
);
const permissionError = computed(() => {
  if (!grant.value) return tr('当前账号无权访问此租户');
  if (!visibleNav.value.some((item) => item.key === section.value))
    return tr('当前账号缺少访问权限');
  return "";
});
</script>
<template>
  <div v-if="!session" class="login">
    <form class="loginCard" @submit.prevent="authenticate">
      <div class="mark"><Network /></div>
      <h1>{{ tr('设备运维控制台') }}</h1>
      <button type="button" @click="switchLanguage">{{ locale === 'en' ? '简体中文' : 'English' }}</button>
      <label
        >{{ tr('人员账号') }}<input
          v-model.trim="loginName"
          required
          autocomplete="username"
          autofocus /></label
      ><label
        >{{ tr('个人访问密钥') }}<input
          v-model="loginKey"
          required
          type="password"
          autocomplete="current-password"
      /></label>
      <p v-if="error" role="alert">{{ error }}</p>
      <button class="primary" :disabled="busy">{{ tr('登录') }}</button>
    </form>
  </div>
  <div v-else class="shell">
    <aside :class="{ expanded: menuOpen }">
      <div class="sidebar-content">
        <div class="brand">
          <span class="mark"><Network /></span><span>IoT Console</span
          ><button
            class="mobile-menu"
            :aria-label="tr('导航菜单')"
            :aria-expanded="menuOpen"
            @click="menuOpen = !menuOpen"
          >
            <component :is="menuOpen ? X : Menu" />
          </button>
        </div>
        <div class="aside-body">
          <TenantSwitcher
            :current="tenant"
            :tenants="Object.keys(session.tenants)"
            @select="go($event, 'overview')"
          />
          <nav :aria-label="tr('主导航')">
            <template
              v-for="group in [tr('工作空间'), tr('平台运维'), tr('访问管理')]"
              :key="group"
            >
              <div
                class="nav-group"
                v-if="visibleNav.some((n) => n.group === group)"
              >
                <small>{{ group }}</small>
                <button
                  v-for="n in visibleNav.filter((n) => n.group === group)"
                  :key="n.key"
                  :class="{ active: section === n.key }"
                  :aria-current="section === n.key ? 'page' : undefined"
                  @click="
                    menuOpen = false;
                    go(tenant, n.key);
                  "
                >
                  <component :is="n.icon" />{{ n.label }}
                </button>
              </div> </template
            ><a
              v-if="session.grafanaURL && !session.platformAlerts"
              :href="session.grafanaURL"
              target="_blank"
              rel="noopener noreferrer"
              >{{ tr('Grafana 监控 ↗') }}</a
            >
          </nav>
          <button type="button" class="language" @click="switchLanguage">{{ locale === 'en' ? '简体中文' : 'English' }}</button>
          <div class="account">
            <span class="avatar">{{
              session.user.slice(0, 1).toUpperCase()
            }}</span
            ><span>{{ session.user }}</span
            ><button :aria-label="tr('退出')" :title="tr('退出')" @click="logout">
              <LogOut />
            </button>
          </div>
        </div>
      </div>
    </aside>
    <main>
      <header>
        <div class="crumb">
          <Blocks />
          <span>{{
            platformView
              ? tr('平台运维')
              : ["tenants", "people", "audit"].includes(section)
                ? tr('访问管理')
                : tenant
          }}</span
          ><ChevronRight /><b>{{ title }}</b>
        </div>
        <button
          class="refresh"
          @click="refreshPage"
          :disabled="refreshingAccess || activePage?.refreshDisabled"
        >
          <RefreshCw />{{ tr('刷新') }}
        </button>
      </header>
      <p v-if="permissionError" class="error" role="alert">
        {{ permissionError }}
      </p>
      <template v-else-if="grant">
        <div
          v-if="section !== 'overview' && section !== 'devices'"
          class="heading"
        >
          <h1>{{ title }}</h1>
        </div>
        <p v-if="error" class="error" role="alert">{{ error }}</p>
        <DevicePage
          v-if="section === 'devices'"
          :tenant="tenant"
          :access-enabled="!!session.deviceAccess"
          :fleet-enabled="!!session.fleet"
          ref="activePage"
          :key="pageKey"
          :base="sub"
          :id="id"
          :grant="grant"
          :api="api"
          :refresh-key="refreshKey"
          @navigate="navigate"
        />
        <CommandPage
          v-else-if="section === 'commands'"
          ref="activePage"
          :key="pageKey"
          :base="sub"
          :id="id"
          :grant="grant"
          :api="api"
          :refresh-key="refreshKey"
          @navigate="navigate"
        />
        <OverviewPage
          v-else-if="section === 'overview'"
          ref="activePage"
          :key="pageKey"
          :base="sub"
          :tenant="tenant"
          :platform="session.platformAlerts"
          :api="api"
          :refresh-key="refreshKey"
          @navigate="navigate"
        />
        <OperationsPage
          v-else-if="platformView"
          ref="activePage"
          :key="pageKey"
          :tenant="tenant"
          :monitoring="section === 'monitoring'"
          :grafanaURL="session.grafanaURL"
          :api="api"
          :refresh-key="refreshKey"
        />
        <OTAWorkspace
          v-else-if="rolloutId"
          ref="activePage"
          :key="pageKey"
          :job-id="rolloutId"
          :base="sub + '/fleet'"
          :api="api"
          :editable="!!(grant.write && grant.registerDevices)"
          :refresh-key="refreshKey"
        />
        <FleetWorkspace
          ref="activePage"
          v-else-if="section === 'fleet'"
          :key="JSON.stringify([session.user, tenant, fleetVisit])"
          :initial-tab="fleetTab"
          @navigate="fleetNavigate"
          :tenant="tenant"
          :device-id="id"
          :upload-origin="session.otaUploadOrigin"
          :grant="grant"
          :api="api"
          :refresh-key="refreshKey"
        />
        <PeopleManager
          v-else-if="section === 'people'"
          :key="pageKey + refreshKey"
          :api="api"
          :user="session.user"
        />
        <AuditEvents
          v-else-if="section === 'audit'"
          ref="activePage"
          :key="pageKey"
          :refresh-key="refreshKey"
          :api="api"
        />
        <TenantAccess
          v-else-if="section === 'tenants'"
          :tenants="session.tenants"
          @select="go($event, 'overview')"
        />
      </template>
    </main>
  </div>
</template>
