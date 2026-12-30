import { can, menuAllowed } from "./permissions";
import { computed, onMounted, onUnmounted, ref, watch, type Ref } from "vue";
import { Activity, BellRing, Users, ClipboardList, Cpu, Layers3, LayoutDashboard, Terminal } from "@lucide/vue";
import { locale, tr } from "./i18n.ts";
import { navigation } from "./locales/navigation";
import type { Session } from "./useConsoleSession";

const labels = navigation[locale];
const nav = [
  {
    key: "overview",
    label: labels.overview,
    icon: LayoutDashboard,
    group: labels.workspace,
    tenantRequired: true,
  },
  { key: "devices", label: labels.devices, icon: Cpu, group: labels.workspace, tenantRequired: true },
  {
    key: "fleet",
    label: labels.fleet,
    icon: Activity,
    group: labels.workspace,
    tenantRequired: true,
    fleet: true,
  },
  { key: "commands", label: labels.commands, icon: Terminal, group: labels.workspace, tenantRequired: true },
  {
    key: "monitoring",
    label: labels.monitoring,
    icon: Activity,
    group: labels.operations,
    platform: true,
  },
  {
    key: "alerts",
    label: labels.alerts,
    icon: BellRing,
    group: labels.operations,
    platform: true,
  },
  {
    key: "audit",
    label: labels.audit,
    icon: ClipboardList,
    group: labels.access,
    permission: "audit",
  },
  {
    key: "people",
    label: labels.people,
    icon: Users,
    group: labels.access,
    permission: "manageUsers",
  },
  { key: "tenants", label: labels.tenants, icon: Layers3, group: labels.access },
];

export function useConsoleNavigation(session: Ref<Session | undefined>) {
  const locationKey = ref(location.hash);
  const fleetVisit = ref(0);
  const fleetTab = computed(() => new URLSearchParams(locationKey.value.split("?")[1]).get("tab"));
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
  const firstTenant = computed(() => Object.keys(session.value?.tenants ?? {})[0]);
  const tenant = computed(() => firstTenant.value ? path.value[0] || firstTenant.value : "");
  const grant = computed(() => {
    const grants = session.value?.tenants;
    return grants && Object.hasOwn(grants, tenant.value) ? grants[tenant.value] : undefined;
  });
  const visibleNav = computed(() =>
    nav.filter(
      (n) =>
        (!n.tenantRequired || menuAllowed(grant.value, n.key)) &&
        (!n.platform || session.value?.platformAlerts) &&
        (!n.fleet || session.value?.fleet) &&
        (!n.permission ||
          (n.permission === "audit"
            ? session.value?.audit
            : session.value?.manageUsers)),
    ),
  );
  const section = computed(() => {
    if (!firstTenant.value) {
      const requested = path.value.length === 1 ? path.value[0] : path.value[1];
      return visibleNav.value.find(n => n.key === requested)?.key
        ?? visibleNav.value.find(n => n.key === "people")?.key
        ?? visibleNav.value[0]?.key ?? "tenants";
    }
    return nav.find(n => n.key === path.value[1])?.key ?? visibleNav.value[0]?.key ?? "tenants";
  });
  // A platform account can outlive its last tenant. Drop stale tenant paths
  // on session restore, permission refresh and browser history navigation.
  watch([session, locationKey], () => {
    if (!session.value) return;
    let hash = "#/" + section.value;
    if (firstTenant.value) {
      // After gaining tenant access a bookmarked platform-only link still
      // points to its section. An actual tenant with this name takes priority.
      const [name] = path.value;
      if (path.value.length !== 1 || grant.value ||
          !visibleNav.value.some(n => !n.tenantRequired && n.key === name)) return;
      hash = "#/" + encodeURIComponent(firstTenant.value) + "/" + name;
    }
    if (location.hash !== hash) history.replaceState(null, "", hash);
    locationKey.value = hash;
  });
  const id = computed(() => tenant.value ? path.value[2] || "" : "");
  const rolloutId = computed(() => section.value === "fleet" && id.value === "ota" && path.value[3] === "jobs" ? path.value[4] || "" : "");
  const commandView = computed(() => section.value === "commands" && !!id.value);
  const title = computed(() =>
    commandView.value
      ? labels.command
      : rolloutId.value ? labels.ota
      : section.value === "devices" && id.value
        ? labels.device
        : nav.find((n) => n.key === section.value)!.label,
  );
  const platformView = computed(() =>
    ["alerts", "monitoring"].includes(section.value),
  );
  const sub = computed(() => "/tenants/" + encodeURIComponent(tenant.value));
  function enterTenant(t = firstTenant.value) {
    if (!t) return;
    const target = nav.find(n => n.tenantRequired && (!n.fleet || session.value?.fleet) && menuAllowed(session.value?.tenants[t], n.key));
    go(t, target?.key || "tenants");
  }
  function go(t: string, s: string, item = "") {
    location.hash =
      "/" + [...(t ? [t] : []), s, ...(item ? [item] : [])].map(encodeURIComponent).join("/");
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
  function navigate(section: string, id?: string) {
    go(tenant.value, section, id);
  }
  const pageKey = computed(() =>
    JSON.stringify([session.value?.user, tenant.value, section.value, id.value, rolloutId.value]),
  );
  const permissionError = computed(() => {
    if (!grant.value && nav.find(n => n.key === section.value)?.tenantRequired)
      return tr('当前账号无权访问此租户');
    if ((section.value === "fleet" && (rolloutId.value || fleetTab.value === "ota") && !can(grant.value, "ota:view")) ||
        !visibleNav.value.some((item) => item.key === section.value))
      return tr('当前账号缺少访问权限');
    return "";
  });

  onMounted(() => window.addEventListener("hashchange", hashChange));
  onUnmounted(() => window.removeEventListener("hashchange", hashChange));
  return {
    locationKey, fleetVisit, fleetTab, tenant, grant, visibleNav, section, id,
    rolloutId, title, platformView, sub, go, enterTenant, fleetNavigate, navigate,
    pageKey, permissionError,
  };
}
