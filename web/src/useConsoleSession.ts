import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { tr } from "./i18n";
import { createConsoleRequest } from "./request";
import type { Grant } from "./workspace";
import { usePageRequest } from "./composables/usePageRequest";

export type Session = {
  manageUsers: boolean;
  audit: boolean;
  grafanaURL?: string;
  platformAlerts: boolean;
  fleet?: boolean;
  otaUploadOrigin?: string;
  deviceAccess?: boolean;
  user: string;
  displayName?: string;
  tenants: Record<string, Grant>;
};

type Operation = "startup" | "login" | "oidc" | "logout" | "refresh";

function takeLoginError() {
  const url = new URL(location.href);
  const code = url.searchParams.get("oidc");
  if (!code) return "";
  url.searchParams.delete("oidc");
  history.replaceState(history.state, "", url);
  if (code === "pending") return tr("统一登录验证成功，账号待授权。请联系管理员分配租户或授予平台权限后重新登录。");
  if (code === "email") return tr("未获取到组织已验证的邮箱，请联系管理员");
  if (code === "denied") return tr("此身份尚未获得访问权限，请联系管理员");
  if (code === "unavailable") return tr("统一登录服务暂不可用，请稍后重试");
  return tr("统一登录未完成或已过期，请重试");
}

export function useConsoleSession() {
  const session = ref<Session>();
  const loginName = ref("");
  const loginKey = ref("");
  const callbackError = takeLoginError();
  const oidcEnabled = ref(false);
  const loginMode = ref<"local" | "oidc">(callbackError ? "oidc" : "local");
  const api = createConsoleRequest(session);
  const { busy: pending, error, run } = usePageRequest();
  const operation = ref<Operation>("startup");
  const initializing = computed(() => pending.value && operation.value === "startup");
  const refreshingAccess = computed(() => pending.value && operation.value === "refresh");
  const redirecting = ref(false);
  const busy = computed(() => redirecting.value || (pending.value && !initializing.value && !refreshingAccess.value));

  // A login or logout supersedes any session read. Never overlap cookie writes.
  async function update(next: Operation) {
    if (busy.value || (next === "refresh" && pending.value)) return false;
    operation.value = next;
    const previous = session.value;
    let applied = false;
    await run(async (current, signal) => {
      if (next === "oidc") {
        const result = await api<{ url: string }>("/oidc/start", "POST", { fragment: location.hash });
        if (!current()) return;
        loginKey.value = "";
        location.assign(result.url);
        redirecting.value = true;
        return;
      }
      if (next === "logout") {
        await api("/session", "DELETE");
        if (!current()) return;
        session.value = undefined;
        loginMode.value = "local";
        location.hash = "";
        applied = true;
        return;
      }
      if (next === "login") {
        await api("/session", "POST", { user: loginName.value, key: loginKey.value });
        if (!current()) return;
        loginKey.value = "";
      }
      try {
        const updated = await api<Session>("/session", {
          signal,
          onHeaders: headers => { oidcEnabled.value = headers.get("X-Console-OIDC") === "1"; },
        });
        // A separate API request can also expire the session during a refresh.
        if (!current() || session.value !== previous) return;
        session.value = updated;
        applied = true;
      } catch (cause) {
        if (next === "startup" && (cause as { status?: number }).status === 401) {
          if (current() && loginMode.value === "oidc") error.value = callbackError;
          return;
        }
        if (session.value === previous) throw cause;
      }
    });
    return applied;
  }

  // Back navigation from the identity provider may restore this page from cache.
  function resume(event: PageTransitionEvent) {
    if (event.persisted && redirecting.value) {
      redirecting.value = false;
      void update("startup");
    }
  }
  onMounted(() => {
    window.addEventListener("pageshow", resume);
    void update("startup");
  });
  onBeforeUnmount(() => window.removeEventListener("pageshow", resume));
  return {
    session, api, loginName, loginKey, busy, error, initializing, refreshingAccess,
    loginMode, oidcEnabled,
    signIn: () => update(loginMode.value === "oidc" ? "oidc" : "login"),
    logout: () => update("logout"),
    refreshAccess: () => update("refresh"),
  };
}
