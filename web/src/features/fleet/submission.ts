import { tr } from "../../i18n.ts";
import { complete, digest, maxAttempts, retryWindow, type RequestJournal } from "../../composables/requestJournal.ts";

export type Attempt = { hash: string; created: number; id: string; version?: number; confirmed?: true };
export type Journal = RequestJournal<Attempt> & {
  signal: AbortSignal;
  post<T>(body: unknown): Promise<T>;
};

function snapshot(draft: unknown) {
  return JSON.stringify(draft, (_, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]]))
      : value,
  );
}

// The three mutations use either a generated request ID or a product version.
// Persist only that identity. Reconstruct the body from a matching draft.
export function createSubmission<Draft extends object, Body extends Draft & { id: string; version?: number }, Result>(
  prepare: (draft: Draft) => Body | Promise<Body>,
  send: (body: Body) => Promise<Result>,
  journal: Journal,
  apply?: (result: Result) => void,
) {
  let busy = false;
  return async (draft: Draft) => {
    if (busy) throw Error(tr("上一项操作尚未完成，请稍后重试"));
    busy = true;
    try {
      const text = snapshot(draft);
      const hash = await digest(text);
      journal.signal?.throwIfAborted();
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
        if (!previous && journal.read().length >= maxAttempts)
          throw Error(tr("未确认的草稿过多，请先重试并核对原操作结果"));
        body = await prepare(copy);
        journal.signal?.throwIfAborted();
        saved = { hash, created: Date.now(), id: body.id, version: body.version };
        // Replace in one write. A failed preparation or storage write leaves
        // the previous identity available for inspection.
        const entries = journal.read().filter(a => !previous || !sameAttempt(a, previous));
        journal.write([...entries, saved]);
      }
      let result: Result;
      try {
        result = await send(body);
      } catch (error) {
        if (error instanceof Error && "status" in error && typeof error.status === "number" &&
            [400, 409, 413, 422].includes(error.status)) {
          try { forget(journal, saved); } catch { /* The server rejection takes precedence. */ }
        }
        throw error;
      }
      complete(journal, saved, sameAttempt);
      journal.signal?.throwIfAborted();
      apply?.(result);
      return body;
    } finally { busy = false; }
  };
}

export function identity(a: Attempt) {
  return JSON.stringify([a.hash, a.created, a.id, a.version]);
}

function sameAttempt(a: Attempt, b: Attempt) {
  return identity(a) === identity(b);
}

export function forget(journal: Journal, item: Attempt) {
  journal.write(journal.read().filter(a => !sameAttempt(a, item)));
}
