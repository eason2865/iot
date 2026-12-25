import { inject, shallowRef, type InjectionKey } from "vue";
import { tr } from "../../i18n.ts";
import type { Attempt, Journal } from "./submission.ts";

export const submissionUser: InjectionKey<() => string> = Symbol("submissionUser");

export function useJournal(resource: string) {
  const user = inject(submissionUser)!();
  const key = "fleet-attempts:" + JSON.stringify([user, resource]);
  const entries = shallowRef<Attempt[]>([]);
  const unavailable = () => Error(tr("无法读取或保存请求标识，请检查浏览器会话存储"));
  const pendingCleanup = shallowRef<Attempt>();
  const journal: Journal = {
    cleanupFailed(item) { pendingCleanup.value = item; },
    get cleanupWarning() {
      const item = pendingCleanup.value;
      return !!item && entries.value.some(a => a.hash === item.hash && a.created === item.created);
    },
    read() {
      try {
        const data = JSON.parse(sessionStorage.getItem(key) ?? "[]");
        if (!Array.isArray(data) || !data.every(a => a && typeof a.hash === "string" &&
            Number.isFinite(a.created) && typeof a.id === "string" &&
            (a.version === undefined || Number.isSafeInteger(a.version)))) throw unavailable();
        return entries.value = data;
      } catch { throw unavailable(); }
    },
    write(data) {
      try {
        if (data.length) sessionStorage.setItem(key, JSON.stringify(data));
        else sessionStorage.removeItem(key);
        entries.value = data;
      } catch { throw unavailable(); }
    },
  };
  // Reads remain available when the browser blocks storage. Mutations fail
  // before sending if the retry identity cannot be durably recorded.
  try { journal.read(); } catch { /* reported on submission */ }
  return { entries, journal };
}
