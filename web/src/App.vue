<script setup lang="ts">
import { tr } from "./i18n";
import { can } from "./permissions";
import LoginCard from "./LoginCard.vue";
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
  session, api, loginName, loginKey, loginMode, oidcEnabled, initializing, busy, error,
  signIn, logout, refreshingAccess, refreshAccess,
} = useConsoleSession();
provideRequestSession(() => session.value?.user);
const {
  locationKey, fleetVisit, fleetTab, tenant, grant, visibleNav, section, id,
  rolloutId, title, platformView, sub, go, enterTenant, fleetNavigate, navigate,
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
    !grant.value ||
    !visibleNav.value.some((n) => n.key === section.value)
  )
    enterTenant();
}

function refreshPage() {
  if (section.value === "tenants") return refreshAccess();
  refreshKey.value++;
}
</script>
<template>
  <LoginCard
    v-if="!session"
    v-model:name="loginName"
    v-model:access-key="loginKey"
    v-model:mode="loginMode"
    :oidc-enabled="oidcEnabled"
    :initializing="initializing"
    :error="error"
    :busy="busy"
    @update:mode="error = ''"
    @submit="authenticate"
  />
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
            v-if="tenant"
            :current="tenant"
            :tenants="Object.keys(session.tenants)"
            @select="enterTenant($event)"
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
              (session.displayName || session.user).slice(0, 1).toUpperCase()
            }}</span
            ><span :title="session.user">{{ session.displayName || session.user }}</span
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
            <b>{{ tenant || title }}</b>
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
      <template v-else>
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
          v-if="grant && section === 'devices'"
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
          v-else-if="grant && section === 'commands'"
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
          v-else-if="grant && section === 'overview'"
          ref="activePage"
          :key="pageKey"
          :base="sub"
          :tenant="tenant"
          :show-commands="can(grant,'command:view')"
          :show-devices="can(grant,'device:view')"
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
          :grant="grant"
          :monitoring="section === 'monitoring'"
          :grafanaURL="session.grafanaURL"
          :api="api"
          :refresh-key="refreshKey"
        />
        <OTAWorkspace
          v-else-if="grant && rolloutId"
          ref="activePage"
          :key="pageKey"
          :job-id="rolloutId"
          :base="sub + '/fleet'"
          :api="api"
          :grant="grant"
          :refresh-key="refreshKey"
        />
        <FleetWorkspace
          ref="activePage"
          v-else-if="grant && section === 'fleet'"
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
          :own-roles="Object.values(session.tenants).flatMap(g => g.roles ?? [])"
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
          @select="enterTenant($event)"
        />
      </template>
    </main>
  </div>
</template>
