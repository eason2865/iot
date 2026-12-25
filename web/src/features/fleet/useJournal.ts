import { inject, shallowRef, type InjectionKey } from "vue";
import { tr } from "../../i18n.ts";
import { sameAttempt, type Attempt, type Journal } from "./submission.ts";

export const submissionUser: InjectionKey<() => string> = Symbol("submissionUser");

export function useJournal(resource: string) {
  const user = inject(submissionUser)!();
  const key = "fleet-attempts:" + JSON.stringify([user, resource]);
  const entries = shallowRef<Attempt[]>([]);
  const unavailable = () => Error(tr("无法读取或保存请求标识，请检查浏览器会话存储"));
  const journal: Journal = {
    cleanupFailed(item) {
      entries.value = entries.value.map(a => sameAttempt(a, item) ? { ...a, confirmed: true } : a);
    },
    get cleanupWarning() { return entries.value.some(a => a.confirmed); },
    read() {
      try {
        const data = JSON.parse(sessionStorage.getItem(key) ?? "[]");
        if (!Array.isArray(data) || !data.every(a => a && typeof a.hash === "string" &&
            (a.confirmed === undefined || a.confirmed === true) && Number.isFinite(a.created) && typeof a.id === "string" &&
            (a.version === undefined || Number.isSafeInteger(a.version)))) throw unavailable();
        const confirmed = entries.value.filter(a => a.confirmed);
        for (const item of data) {
          if (confirmed.some(a => sameAttempt(a, item))) item.confirmed = true;
        }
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
