import { ref } from "vue";
import { tr } from "../../i18n.ts";

type Attempt = { digest: string; key: string; at: number };

// DevicePage is keyed by user, tenant and device. Never persist the payload.
// Keep unresolved attempts separate so editing B does not lose A's retry key.
export function useCommandRequests(user: string, tenant: string, device: string) {
  const name = "command-requests:" + JSON.stringify([user, tenant, device]);
  const pending = ref<Attempt[]>([]);
  let rejected: Attempt | undefined;
  let unavailable = false;
  try {
    const saved = JSON.parse(sessionStorage.getItem(name) ?? "[]");
    if (!Array.isArray(saved) || !saved.every(a => typeof a?.digest === "string" &&
      typeof a.key === "string" && Number.isFinite(a.at))) throw Error();
    pending.value = saved;
  } catch {
    unavailable = true;
  }

  function save(attempts: Attempt[]) {
    try {
      if (unavailable) throw Error();
      if (attempts.length) sessionStorage.setItem(name, JSON.stringify(attempts));
      else sessionStorage.removeItem(name);
    } catch {
      throw Error(tr("无法保存命令请求标识，请检查浏览器存储设置"));
    }
    pending.value = attempts;
  }

  async function prepare(body: string, current: () => boolean) {
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(body));
    if (!current()) return;
    const digest = btoa(String.fromCharCode(...new Uint8Array(bytes)));
    const existing = pending.value.find(a => a.digest === digest);
    if (existing) return existing;
    const key = rejected?.digest === digest ? rejected.key : crypto.randomUUID();
    const attempt = { digest, key, at: Date.now() };
    save([...pending.value, attempt]);
    return attempt;
  }

  function finish(key: string, invalid = false) {
    rejected = invalid ? pending.value.find(a => a.key === key) : undefined;
    save(pending.value.filter(a => a.key !== key));
  }
  return { pending, prepare, finish };
}
