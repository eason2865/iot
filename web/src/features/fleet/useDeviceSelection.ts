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
  const draftRevision = ref(0);
  function resetDraft() {
    siteEdit.value = selected.value?.siteId ?? "";
    nextSecret.value = "";
    draftRevision.value = selected.value?.revision ?? 0;
  }
  const alarm = ref<Alarm>();
  const selectionKey = ref(0);

  function clearSelection() {
    selected.value = deviceModel.value = alarm.value = undefined;
    resetDraft();
    selectionKey.value++;
  }
  async function selectDevice(target: Device | string, focus?: Alarm) {
    clearSelection();
    const device = typeof target === "string" ? await request<Device>(devicePath(target)) : target;
    if (device.modelVersion > 0)
      deviceModel.value = await definition(device.productId, device.modelVersion);
    alarm.value = focus;
    selected.value = device;
    resetDraft();
  }
  async function refreshDevice() {
    const previous = selected.value;
    if (!previous) return;
    const device = await request<Device>(devicePath(previous.deviceId));
    if (device.productId !== previous.productId || device.modelVersion !== previous.modelVersion)
      return selectDevice(device);
    const clean = siteEdit.value === previous.siteId && !nextSecret.value;
    selected.value = device;
    if (clean) resetDraft();
  }
  async function updateDevice(change: Record<string, unknown>) {
    if (!selected.value) return;
    const revision = "siteId" in change || "secret" in change ? draftRevision.value : selected.value.revision;
    await request(devicePath(selected.value.deviceId), "PATCH", { ...change, revision });
    if ("secret" in change) nextSecret.value = "";
    if ("siteId" in change) siteEdit.value = selected.value.siteId;
    message.value = "设备已更新";
    await refreshDevice();
    await loadDevices();
  }
  return {
    selected,
    deviceModel,
    siteEdit,
    draftRevision,
    resetDraft,
    nextSecret,
    alarm,
    selectionKey,
    clearSelection,
    selectDevice,
    refreshDevice,
    updateDevice,
  };
}
