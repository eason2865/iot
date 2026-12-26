import { tr } from "../../i18n.ts";
import { onBeforeUnmount, ref } from "vue";
import type { Request, RequestOptions } from "../../request";
import { messageOf } from "../../workspace";

// The router keys each workspace by tenant/resource. Once it is gone, stop
// chained operations (notably upload → registration and lookup → publish).
export function useWorkspaceActions(api: Request, base: string) {
  const lifetime = new AbortController();
  const { signal } = lifetime;
  onBeforeUnmount(() => lifetime.abort());

  const request: Request = async <T>(
    path: string,
    options?: RequestOptions,
    body?: unknown,
    key?: string,
  ) => {
    signal.throwIfAborted();
    const init = typeof options === "string" ? { method: options } : options;
    // Let an already submitted mutation finish. Aborting the browser request
    // cannot undo a server-side change, and retries may need its response.
    const read = (init?.method ?? "GET") === "GET";
    const readSignal = init?.signal ? AbortSignal.any([signal, init.signal]) : signal;
    if (read) {
      const result = await api<T>(base + path, { ...init, signal: readSignal }, body, key);
      readSignal.throwIfAborted();
      return result;
    }
    const result = await submitWrite(() => api<T>(base + path, options, body, key));
    signal.throwIfAborted();
    return result;
  };

  return { request, signal, ...useAction(signal) };
}

// One lock and feedback channel per group of operations that mutate the same data.
export function useAction(signal: AbortSignal) {
  const busy = ref(false);
  const failure = ref("");
  const message = ref("");
  async function run(work: () => Promise<void>) {
    if (busy.value) {
      failure.value = tr('上一项操作尚未完成，请稍后重试');
      return;
    }
    busy.value = true;
    failure.value = message.value = "";
    try {
      await work();
    } catch (cause) {
      if (!signal.aborted) failure.value = messageOf(cause);
    } finally {
      busy.value = false;
    }
  }

  return { run, busy, failure, message };
}

// Keep controls locked until every parallel read has finished, even if one
// fails. Otherwise a late response could replace data from the next refresh.
export async function finishReads(...reads: Promise<void>[]) {
  const results = await Promise.allSettled(reads);
  for (const result of results) {
    if (result.status === "rejected") throw result.reason;
  }
}

// A committed write should never look like a failed submission on a stale view.
export async function refreshAfterCommit(read: () => Promise<void>) {
  try { await read(); }
  catch (cause) {
    throw Error(tr("提交成功，刷新失败，请重新读取") + " · " + messageOf(cause));
  }
}

// A transport failure does not tell us whether the server committed.
export async function submitWrite<T>(write: () => Promise<T>) {
  try { return await write(); }
  catch (cause) {
    if (cause instanceof TypeError || cause instanceof SyntaxError)
      throw Error(tr("未收到完整提交结果，请先查询原操作再决定是否重试") + " · " + messageOf(cause));
    throw cause;
  }
}
