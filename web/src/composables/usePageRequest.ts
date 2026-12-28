import { onBeforeUnmount, ref } from "vue";
import { messageOf } from "../workspace";

// Route pages are keyed by tenant and resource. Refreshes and filter changes can
// also overlap within a page, so only the latest request may update its state.
export function usePageRequest() {
  const busy = ref(false);
  const error = ref("");
  let active = new AbortController();
  onBeforeUnmount(() => active.abort());
  function guard() {
    const { signal } = active;
    return () => !signal.aborted;
  }
  async function run(work: (current: () => boolean, signal: AbortSignal) => Promise<void>) {
    active.abort();
    active = new AbortController();
    const current = guard();
    busy.value = true;
    error.value = "";
    try {
      await work(current, active.signal);
    } catch (cause) {
      if (current()) error.value = messageOf(cause);
    } finally {
      if (current()) busy.value = false;
    }
  }
  return { busy, error, guard, run };
}
