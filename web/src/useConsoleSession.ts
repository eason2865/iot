import { onMounted, ref } from "vue";
import { createConsoleRequest } from "./request";
import { messageOf as msg, type Grant } from "./workspace";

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

export function useConsoleSession() {
  const session = ref<Session>(),
    loginName = ref(""),
    loginKey = ref(""),
    error = ref(""),
    busy = ref(false);
  const api = createConsoleRequest(session);
  async function signIn() {
    if (busy.value) return false;
    busy.value = true;
    error.value = "";
    try {
      await api("/session", "POST", {
        user: loginName.value,
        key: loginKey.value,
      });
      loginKey.value = "";
      session.value = await api<Session>("/session");
      return true;
    } catch (e) {
      error.value = msg(e);
      return false;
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
    try {
      session.value = await api<Session>("/session");
    } catch (e) {
      if ((e as {status?: number}).status !== 401) error.value = msg(e);
    }
  });
  const refreshingAccess = ref(false);
  async function refreshAccess() {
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

  return { session, api, loginName, loginKey, busy, error, signIn, logout, refreshingAccess, refreshAccess };
}
