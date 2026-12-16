import { tr } from "../../i18n.ts";
// Snapshot a JSON draft before the first await. A lost response must not
// allocate a new version or rollout ID when the same draft is submitted again.
export function createSubmission<Draft, Body>(
  prepare: (draft: Draft) => Body | Promise<Body>,
  send: (body: Body) => Promise<unknown>,
) {
  let pending: { fingerprint: string; body: Body } | undefined;
  let busy = false;
  return async (draft: Draft) => {
    if (busy) throw Error(tr('上一项操作尚未完成，请稍后重试'));
    busy = true;
    try {
      const fingerprint = JSON.stringify(draft);
      if (pending?.fingerprint !== fingerprint) {
        pending = { fingerprint, body: await prepare(JSON.parse(fingerprint)) };
      }
      const { body } = pending;
      await send(body);
      pending = undefined;
      return body;
    } catch (error) {
      // A definitive version conflict requires a new, explicit submission.
      if (error instanceof Error && "status" in error && error.status === 409) pending = undefined;
      throw error;
    } finally {
      busy = false;
    }
  };
}
