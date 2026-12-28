import { computed, onMounted, ref } from "vue";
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
  tenants: Record<string, Grant>;
};

type Operation = "startup" | "login" | "logout" | "refresh";

export function useConsoleSession() {
  const session = ref<Session>();
  const loginName = ref("");
  const loginKey = ref("");
  const api = createConsoleRequest(session);
  const { busy: pending, error, run } = usePageRequest();
  const operation = ref<Operation>("startup");
  const initializing = computed(() => pending.value && operation.value === "startup");
  const refreshingAccess = computed(() => pending.value && operation.value === "refresh");
  const busy = computed(() => pending.value && (operation.value === "login" || operation.value === "logout"));

  // A login or logout supersedes any session read. Never overlap cookie writes.
  async function update(next: Operation) {
    if (busy.value || (next === "refresh" && pending.value)) return false;
    operation.value = next;
    const previous = session.value;
    let applied = false;
    await run(async (current, signal) => {
      if (next === "logout") {
        await api("/session", "DELETE");
        if (!current()) return;
        session.value = undefined;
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
        const updated = await api<Session>("/session", { signal });
        // A separate API request can also expire the session during a refresh.
        if (!current() || session.value !== previous) return;
        session.value = updated;
        applied = true;
      } catch (cause) {
        if (next === "startup" && (cause as { status?: number }).status === 401) return;
        if (session.value === previous) throw cause;
      }
    });
    return applied;
  }

  onMounted(() => update("startup"));
  return {
    session, api, loginName, loginKey, busy, error, initializing, refreshingAccess,
    signIn: () => update("login"),
    logout: () => update("logout"),
    refreshAccess: () => update("refresh"),
  };
}
