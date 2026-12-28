import { ref } from "vue";
import { usePageRequest } from "../../composables/usePageRequest";
import type { Request } from "../../request";
import type { Device } from "../../workspace";

type Health = { online: boolean; lastSeenAt: string };
export function useDeviceStatus(props: { api: Request; base: string; id: string }) {
  const device = ref<Device>();
  const health = ref<Health>();
  const { busy: loadingStatus, error: statusError, run: readStatus } = usePageRequest();
  function loadStatus() {
    if (!props.id) return;
    const endpoint = props.base + "/devices/" + encodeURIComponent(props.id);
    return readStatus(async (current, signal) => {
      const [d, h] = await Promise.all([
        props.api<Device>(endpoint, { signal }),
        props.api<Health>(endpoint + "/status", { signal }),
      ]);
      if (!current()) return;
      device.value = d;
      health.value = h;
    });
  }
  return { device, health, loadingStatus, statusError, loadStatus };
}
