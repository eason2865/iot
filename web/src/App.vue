<script setup lang="ts">
import { tr } from "./i18n";
import DisplayControls from "./DisplayControls.vue";
import { provideRequestSession } from "./composables/requestJournal";
import { ref, watch } from "vue";
import { useCompactScreen } from "./compactScreen";
import {
  Blocks,
  ChevronRight,
  LogOut,
  Menu,
  Network,
  RefreshCw,
  X,
} from "@lucide/vue";
import { useConsoleNavigation } from "./useConsoleNavigation";
import { useConsoleSession } from "./useConsoleSession";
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

const {
  session, api, loginName, loginKey, initializing, busy, error,
  signIn, logout, refreshingAccess, refreshAccess,
} = useConsoleSession();
provideRequestSession(() => session.value?.user);
const {
  locationKey, fleetVisit, fleetTab, tenant, grant, visibleNav, section, id,
  rolloutId, title, platformView, sub, go, fleetNavigate, navigate,
  pageKey, permissionError,
} = useConsoleNavigation(session);
const refreshKey = ref(0);
const compact = useCompactScreen();
const sidebar = ref<HTMLElement>();
function closeMenu() {
  if (sidebar.value instanceof HTMLDialogElement) sidebar.value.close();
}
function openMenu() {
  if (sidebar.value instanceof HTMLDialogElement) sidebar.value.showModal();
}
watch(compact, closeMenu);
const commandCleanupWarning = ref("");
const activePage = ref<{ refreshDisabled: boolean }>();
watch([locationKey, session], () => {
  if (section.value !== "commands" || id.value !== commandCleanupWarning.value) commandCleanupWarning.value = "";
  closeMenu();
  error.value = "";
});
watch(fleetVisit, () => {
  if (compact.value) window.scrollTo(0, 0);
}, { flush: "post" });

async function authenticate() {
  if (!(await signIn()) || !session.value) return;
  if (
    !session.value.tenants[tenant.value] ||
    !visibleNav.value.some((n) => n.key === section.value)
  )
    go(Object.keys(session.value.tenants)[0], "overview");
}

function refreshPage() {
  if (section.value === "tenants") return refreshAccess();
  refreshKey.value++;
}
</script>
<template>
  <div v-if="!session" class="login">
    <form class="loginCard" @submit.prevent="authenticate">
      <div class="login-toolbar">
        <div class="mark"><Network /></div>
        <DisplayControls />
      </div>
      <h1>{{ tr('设备运维控制台') }}</h1>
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
      <p v-if="initializing" role="status">{{ tr('正在检查登录状态…') }}</p>
      <p v-if="error" role="alert">{{ error }}</p>
      <button class="primary" :disabled="busy">{{ tr('登录') }}</button>
    </form>
  </div>
  <div v-else class="shell">
    <component
      :is="compact ? 'dialog' : 'aside'"
      id="console-menu"
      ref="sidebar"
      :aria-label="tr('导航菜单')"
      @click.self="closeMenu"
    >
      <div class="sidebar-content">
        <div class="brand">
          <span class="mark"><Network /></span><span>IoT Console</span>
          <button
            v-if="compact"
            class="mobile-menu"
            :aria-label="tr('关闭')"
            autofocus
            @click="closeMenu"
          >
            <X />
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
                    closeMenu();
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
          <div class="account">
            <span class="avatar">{{
              session.user.slice(0, 1).toUpperCase()
            }}</span
            ><span>{{ session.user }}</span
            ><button :aria-label="tr('退出')" :title="tr('退出')" :disabled="busy" @click="logout">
              <LogOut />
            </button>
          </div>
        </div>
      </div>
    </component>
    <main>
      <header>
        <template v-if="compact">
          <button class="mobile-menu" :aria-label="tr('导航菜单')" aria-haspopup="dialog"
            aria-controls="console-menu" @click="openMenu">
            <Menu />
          </button>
          <div class="mobile-tenant" :title="tenant">
            <span class="mark"><Network /></span>
            <b>{{ tenant }}</b>
          </div>
        </template>
        <div v-else class="crumb">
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
        <DisplayControls />
        <button
          class="refresh"
          :aria-label="tr('刷新')"
          :title="tr('刷新')"
          @click="refreshPage"
          :disabled="busy || refreshingAccess || activePage?.refreshDisabled"
        >
          <RefreshCw aria-hidden="true" /><span>{{ tr('刷新') }}</span>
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
        <p v-if="commandCleanupWarning && section === 'commands' && id === commandCleanupWarning" role="alert">
          {{ tr("操作已成功，但未能清除本地请求标识。请核对操作记录，无需重新提交。") }}
        </p>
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
          @command-cleanup-failed="commandCleanupWarning = $event"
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
