import { tr } from "../../i18n.ts";

const maxDrafts = 32;
const retryWindow = 24 * 60 * 60 * 1000;

// Snapshot before the first await. Keep unresolved operations scoped to this
// workspace. Never silently replace an uncertain request with a fresh ID.
export function createSubmission<Draft, Body>(
  prepare: (draft: Draft) => Body | Promise<Body>,
  send: (body: Body) => Promise<unknown>,
) {
  const pending = new Map<string, { body: Body; created: number }>();
  let busy = false;
  return async (draft: Draft) => {
    if (busy) throw Error(tr("上一项操作尚未完成，请稍后重试"));
    const fingerprint = JSON.stringify(draft);
    busy = true;
    try {
      let entry = pending.get(fingerprint);
      if (entry && Date.now() - entry.created >= retryWindow) {
        if (!confirm(tr("此草稿的请求已超过 24 小时。请先核对原操作结果，确认要重新创建吗？")))
          throw Error(tr("已取消重新创建"));
        pending.delete(fingerprint);
        entry = undefined;
      }
      if (!entry) {
        if (pending.size >= maxDrafts)
          throw Error(tr("未确认的草稿过多，请先重试并核对原操作结果"));
        const body = await prepare(JSON.parse(fingerprint));
        entry = { body, created: Date.now() };
        pending.set(fingerprint, entry);
      }
      try {
        await send(entry.body);
      } catch (error) {
        if (error instanceof Error && "status" in error && typeof error.status === "number" &&
            [400, 409, 413, 422].includes(error.status))
          pending.delete(fingerprint);
        throw error;
      }
      pending.delete(fingerprint);
      return entry.body;
    } finally {
      busy = false;
    }
  };
}
