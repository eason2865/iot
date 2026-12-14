import { ref, type Ref } from "vue";
import type { Request } from "../../request";
import type { Alarm, Device, Model } from "./types";

export const devicePath = (id: string, path = "") => "/devices/" + encodeURIComponent(id) + path;

export function useDeviceSelection(
  request: Request,
  definition: (id: string, version: number) => Promise<Model>,
  loadDevices: () => Promise<void>,
  message: Ref<string>,
) {
  const selected = ref<Device>();
  const deviceModel = ref<Model>();
  const siteEdit = ref("");
  const nextSecret = ref("");
  const alarm = ref<Alarm>();
  const selectionKey = ref(0);

  function clearSelection() {
    selected.value = deviceModel.value = alarm.value = undefined;
    siteEdit.value = nextSecret.value = "";
    selectionKey.value++;
  }
  async function selectDevice(target: Device | string, focus?: Alarm) {
    clearSelection();
    const device = typeof target === "string" ? await request<Device>(devicePath(target)) : target;
    if (device.modelVersion > 0)
      deviceModel.value = await definition(device.productId, device.modelVersion);
    siteEdit.value = device.siteId;
    alarm.value = focus;
    selected.value = device;
  }
  async function refreshDevice() {
    const previous = selected.value;
    if (!previous) return;
    const device = await request<Device>(devicePath(previous.deviceId));
    if (device.productId !== previous.productId || device.modelVersion !== previous.modelVersion)
      return selectDevice(device);
    if (siteEdit.value === previous.siteId) siteEdit.value = device.siteId;
    selected.value = device;
  }
  async function updateDevice(change: Record<string, unknown>) {
    if (!selected.value) return;
    await request(devicePath(selected.value.deviceId), "PATCH", change);
    nextSecret.value = "";
    message.value = "设备已更新";
    await refreshDevice();
    await loadDevices();
  }
  return {
    selected,
    deviceModel,
    siteEdit,
    nextSecret,
    alarm,
    selectionKey,
    clearSelection,
    selectDevice,
    refreshDevice,
    updateDevice,
  };
}
