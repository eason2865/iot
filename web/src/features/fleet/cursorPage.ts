import { ref, shallowRef } from "vue";
import type { Request } from "../../request";

export type CursorPage<T> = { items: T[]; next: string };
type Filters = Record<string, string>;

// Commit records, cursor and filters together. A failed filter change must
// leave the old cursor usable even if the user has since edited the inputs.
export function useCursorPage<T>(
  request: Request,
  resource: string,
  initial: Filters = {},
  cursor: "after" | "before" = "after",
) {
  const items = shallowRef<T[]>([]);
  const next = ref("");
  let applied = { ...initial };
  let active: AbortController | undefined;

  async function load(more = false, filters = applied) {
    if (more && (!next.value || active)) return;
    active?.abort();
    const controller = new AbortController();
    active = controller;
    const snapshot = { ...(more ? applied : filters) };
    const params = new URLSearchParams(snapshot);
    if (more || params.size) params.set(cursor, more ? next.value : "");
    try {
      const page = await request<CursorPage<T>>(resource + (params.size ? "?" + params : ""), {
        signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      applied = snapshot;
      items.value = more ? [...items.value, ...page.items] : page.items;
      next.value = page.next;
    } catch (error) {
      if (!controller.signal.aborted) throw error;
    } finally {
      if (active === controller) active = undefined;
    }
  }
  function reset() {
    active?.abort();
    active = undefined;
    items.value = [];
    next.value = "";
    applied = { ...initial };
  }
  return { items, next, load, reset };
}
