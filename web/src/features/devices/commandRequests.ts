import { tr } from "../../i18n.ts";
import { complete, digest, maxAttempts, retryWindow, useRequestJournal } from "../../composables/requestJournal";

type Attempt = { digest: string; key: string; at: number; confirmed?: true };

// Hash the exact wire body. Editing B must not lose A's retry key.
export function useCommandRequests(tenant: string, device: string) {
  const { entries: pending, journal } = useRequestJournal<Attempt>(
    "command-requests", [tenant, device], a => a.key,
    a => typeof a.digest === "string" && typeof a.key === "string" && Number.isFinite(a.at),
  );
  let rejected: Attempt | undefined;

  async function prepare(body: string, current: () => boolean) {
    const hash = await digest(body);
    if (!current()) return;
    const entries = journal.read();
    const existing = entries.find(a => a.digest === hash);
    if (existing?.confirmed) {
      if (!confirm(tr("相同命令已创建。再次下发可能导致设备重复执行，确定要创建新命令吗？"))) return;
    } else if (existing) {
      if (Date.now() - existing.at >= retryWindow &&
          !confirm(tr("此命令已超过 24 小时未确认。请先查询下发结果，仍要使用原标识重试吗？"))) return;
      return existing;
    } else {
      if (entries.length >= maxAttempts) throw Error(tr("待核对的命令过多，请先查询下发结果并清除已核对的标识"));
      if (entries.some(a => !a.confirmed) && !confirm(tr(
        "此设备还有命令未确认。修改载荷（包括空格）或有效期后重新下发，设备可能重复执行。建议先查询下发结果。仍要创建新命令吗？",
      ))) return;
    }
    const key = !existing && rejected?.digest === hash ? rejected.key : crypto.randomUUID();
    const attempt = { digest: hash, key, at: Date.now() };
    journal.write([...entries.filter(a => a.key !== existing?.key), attempt]);
    return attempt;
  }

  function forget(key: string) {
    journal.write(journal.read().filter(a => a.key !== key));
  }

  function finish(key: string, invalid = false) {
    const item = pending.value.find(a => a.key === key);
    rejected = invalid ? item : undefined;
    if (!item) return true;
    if (!invalid) return complete(journal, item, (a, b) => a.key === b.key);
    try { forget(key); return true; }
    catch { return false; } // Preserve the server rejection.
  }
  // Keep an unseen success queryable without reviving a cleared key or session.
  function markCreated(key: string) {
    const item = pending.value.find(a => a.key === key);
    if (!item) return;
    try {
      const entries = journal.read();
      if (entries.some(a => a.key === key))
        journal.write(entries.map(a => a.key === key ? { ...a, confirmed: true } : a));
    } catch { journal.cleanupFailed?.(item); }
  }
  return { pending, prepare, finish, forget, markCreated };
}
