import { ref } from "vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../composables/usePageRequest";
import { refreshAfterCommit, submitWrite } from "../../composables/workspaceActions";
import type { AccessProfile } from "./accessProfile";

// A successful PUT consumes the revision even when the following GET fails.
export function useDeviceAccess(api: Request, path: string,
  afterRead?: (value: AccessProfile, signal: AbortSignal) => Promise<void>) {
  const profile = ref<AccessProfile>();
  const awaiting = ref(false);
  const saving = ref(false);
  const { run, error, busy } = usePageRequest();
  function load(update?: AccessProfile) {
    // A refresh during PUT is covered by its mandatory read-back. During
    // GET, usePageRequest cancels the previous read and ignores late results.
    if (saving.value || (update && (busy.value || awaiting.value))) return;
    return run(async (current, signal) => {
      if (update) {
        saving.value = true;
        try {
          await submitWrite(() => api(path, "PUT", update));
        } finally {
          saving.value = false;
        }
        if (!current()) return;
        awaiting.value = true;
      }
      const read = async () => {
        const value = await api<AccessProfile>(path, { signal });
        if (!current()) return;
        await afterRead?.(value, signal);
        if (!current()) return;
        profile.value = value;
        awaiting.value = false;
      };
      if (awaiting.value) await refreshAfterCommit(read);
      else await read();
    });
  }
  return { profile, awaiting, busy, error, load };
}
