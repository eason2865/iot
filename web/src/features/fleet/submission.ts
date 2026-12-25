import { tr } from "../../i18n.ts";

const maxDrafts = 32;
const retryWindow = 24 * 60 * 60 * 1000;

export type Attempt = { hash: string; created: number; id: string; version?: number; confirmed?: true };
export type Journal = {
  readonly cleanupWarning?: boolean;
  cleanupFailed?(item: Attempt): void;
  read(): Attempt[];
  write(entries: Attempt[]): void;
};

function snapshot(draft: unknown) {
  return JSON.stringify(draft, (_, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]]))
      : value,
  );
}

async function digest(text: string) {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return btoa(String.fromCharCode(...new Uint8Array(bytes)));
}

// The three mutations use either a generated request ID or a product version.
// Persist only that identity. Reconstruct the body from a matching draft.
export function createSubmission<Draft extends object, Body extends Draft & { id: string; version?: number }>(
  prepare: (draft: Draft) => Body | Promise<Body>,
  send: (body: Body) => Promise<unknown>,
  journal: Journal,
) {
  let busy = false;
  return async (draft: Draft) => {
    if (busy) throw Error(tr("上一项操作尚未完成，请稍后重试"));
    busy = true;
    try {
      const text = snapshot(draft);
      const hash = await digest(text);
      const previous = journal.read().find(item => item.hash === hash);
      const replace = previous && (previous.confirmed || Date.now() - previous.created >= retryWindow);
      if (replace) {
        const question = previous.confirmed
          ? tr("上次相同提交已成功。确定要创建新操作吗？取消后可查询原结果。")
          : tr("此草稿的请求已超过 24 小时。请先核对原操作结果，确认要重新创建吗？");
        if (!confirm(question)) throw Error(tr("已取消重新创建"));
      }
      const copy = JSON.parse(text);
      let body: Body;
      let saved: Attempt;
      if (previous && !replace) {
        saved = previous;
        body = { ...copy, id: saved.id, ...(saved.version === undefined ? {} : { version: saved.version }) };
      } else {
        if (!previous && journal.read().length >= maxDrafts)
          throw Error(tr("未确认的草稿过多，请先重试并核对原操作结果"));
        body = await prepare(copy);
        saved = { hash, created: Date.now(), id: body.id, version: body.version };
        // Replace in one write. A failed preparation or storage write leaves
        // the previous identity available for inspection.
        const entries = journal.read().filter(a => !previous || !sameAttempt(a, previous));
        journal.write([...entries, saved]);
      }
      try {
        await send(body);
      } catch (error) {
        if (error instanceof Error && "status" in error && typeof error.status === "number" &&
            [400, 409, 413, 422].includes(error.status)) {
          try { forget(journal, saved); } catch { /* The server rejection takes precedence. */ }
        }
        throw error;
      }
      // The server has committed. Local cleanup cannot change that result.
      try { forget(journal, saved); } catch {
        try {
          journal.write(journal.read().map(a => sameAttempt(a, saved) ? { ...a, confirmed: true } : a));
        } catch {
          // Storage is entirely unavailable. Keep the confirmation in memory.
          journal.cleanupFailed?.(saved);
        }
      }
      return body;
    } finally { busy = false; }
  };
}

export function sameAttempt(a: Attempt, b: Attempt) {
  return a.hash === b.hash && a.created === b.created && a.id === b.id && a.version === b.version;
}

export function forget(journal: Journal, item: Attempt) {
  journal.write(journal.read().filter(a => !sameAttempt(a, item)));
}
