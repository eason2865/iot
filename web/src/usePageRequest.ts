import { onBeforeUnmount, ref } from "vue";
import { messageOf } from "./workspace";

// Route pages are keyed by tenant and resource. Refreshes and filter changes can
// also overlap within a page, so only the latest request may update its state.
export function usePageRequest() {
  const busy = ref(false);
  const error = ref("");
  let revision = 0;
  onBeforeUnmount(() => revision++);
  function guard() {
    const token = revision;
    return () => token === revision;
  }
  async function run(work: (current: () => boolean) => Promise<void>) {
    revision++;
    const current = guard();
    busy.value = true;
    error.value = "";
    try {
      await work(current);
    } catch (cause) {
      if (current()) error.value = messageOf(cause);
    } finally {
      if (current()) busy.value = false;
    }
  }
  return { busy, error, guard, run };
}
