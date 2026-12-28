import { inject, onScopeDispose, provide, shallowRef, watch, type InjectionKey } from "vue";
import { tr } from "../i18n.ts";

export const maxAttempts = 32;
export const retryWindow = 24 * 60 * 60 * 1000;
type Attempt = { confirmed?: true };
export type RequestJournal<T> = {
  readonly cleanupWarning?: boolean;
  cleanupFailed?(item: T): void;
  read(): T[];
  write(entries: T[]): void;
};

export async function digest(text: string) {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return btoa(String.fromCharCode(...new Uint8Array(bytes)));
}

// Only confirmed identities whose storage update failed need an in-memory
// overlay. Replace it on logout, including session expiry and user switches.
type Session = { updates: EventTarget; user: string; confirmations: Map<string, Set<string>> };
const requestSession: InjectionKey<() => Session | undefined> = Symbol("requestSession");

export function provideRequestSession(user: () => string | undefined) {
  let active: Session | undefined;
  watch(user, name => {
    active?.confirmations.clear();
    active = name ? { updates: new EventTarget(), user: name, confirmations: new Map() } : undefined;
  }, { immediate: true, flush: "sync" });
  provide(requestSession, () => active);
}

export function useRequestJournal<T extends Attempt>(
  namespace: string, scope: string[], identity: (item: T) => string, valid: (item: T) => boolean,
) {
  const current = inject(requestSession)!;
  const session = current()!;
  const key = namespace + ":" + JSON.stringify([session.user, ...scope]);
  const entries = shallowRef<T[]>([]);
  const unavailable = () => Error(tr("无法读取或保存请求标识，请检查浏览器会话存储"));
  const journal: RequestJournal<T> = {
    get cleanupWarning() { return entries.value.some(a => a.confirmed); },
    read() {
      if (session !== current()) throw unavailable();
      try {
        const data = JSON.parse(sessionStorage.getItem(key) ?? "[]");
        if (!Array.isArray(data) || !data.every(a => a && valid(a) &&
          (a.confirmed === undefined || a.confirmed === true))) throw unavailable();
        const confirmed = session.confirmations.get(key);
        if (confirmed) {
          for (const item of data) if (confirmed.has(identity(item))) item.confirmed = true;
        }
        return entries.value = data;
      } catch { throw unavailable(); }
    },
    write(data) {
      if (session !== current()) throw unavailable();
      try {
        if (data.length) sessionStorage.setItem(key, JSON.stringify(data));
        else sessionStorage.removeItem(key);
      } catch { throw unavailable(); }
      entries.value = data;
      session.confirmations.delete(key);
      session.updates.dispatchEvent(new Event(key));
    },
    cleanupFailed(item) {
      if (session !== current()) return;
      const confirmed = session.confirmations.get(key) ?? new Set<string>();
      confirmed.add(identity(item));
      session.confirmations.set(key, confirmed);
      session.updates.dispatchEvent(new Event(key));
      entries.value = entries.value.map(a => confirmed.has(identity(a)) ? { ...a, confirmed: true } : a);
    },
  };
  // Blocking storage must not block read-only views. Recheck before submitting.
  const reload = () => {
    try { journal.read(); } catch { /* reported on submission */ }
  };
  // A different instance can finish the same resource's POST after a remount.
  session.updates.addEventListener(key, reload);
  onScopeDispose(() => session.updates.removeEventListener(key, reload));
  reload();
  return { entries, journal };
}

// Only run after a successful server response. Cleanup cannot undo a commit.
export function complete<T extends Attempt>(journal: RequestJournal<T>, item: T, same: (a: T, b: T) => boolean) {
  try {
    journal.write(journal.read().filter(a => !same(a, item)));
    return true;
  } catch {
    try {
      journal.write(journal.read().map(a => same(a, item) ? { ...a, confirmed: true } : a));
    } catch {
      journal.cleanupFailed?.(item);
    }
    return false;
  }
}
