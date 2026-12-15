import { computed, ref, type Ref } from "vue";
import type { Request } from "../../request";
import type { Alarm, Device, Model } from "./types";

export const devicePath = (id: string, path = "") => "/devices/" + encodeURIComponent(id) + path;

// A field follows refreshes until edited. Only our own confirmed next
// revision may advance the base of an unsaved sibling field.
function registryField() {
  const value = ref("");
  let baseline = "";
  const revision = ref(0);
  function sync(latest: string, version: number, reset = false, ownBase?: number) {
    if (reset || value.value === baseline) {
      value.value = baseline = latest;
      revision.value = version;
    } else if (ownBase === revision.value && version === ownBase + 1) {
      revision.value = version;
    }
  }
  return { value, revision, sync };
}

export function useDeviceSelection(
  request: Request,
  definition: (id: string, version: number) => Promise<Model>,
  loadDevices: () => Promise<void>,
  message: Ref<string>,
) {
  const selected = ref<Device>();
  const deviceModel = ref<Model>();
  const site = registryField();
  const secret = registryField();
  const siteConflict = computed(() => site.revision.value !== selected.value?.revision);
  const secretConflict = computed(() => secret.revision.value !== selected.value?.revision);
  function resetSite() {
    site.sync(selected.value?.siteId ?? "", selected.value?.revision ?? 0, true);
  }
  function resetSecret() {
    secret.sync("", selected.value?.revision ?? 0, true);
  }
  function resetDraft() {
    resetSite();
    resetSecret();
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
  async function refreshDevice(ownBase?: number) {
    const previous = selected.value;
    if (!previous) return;
    const device = await request<Device>(devicePath(previous.deviceId));
    if (device.productId !== previous.productId || device.modelVersion !== previous.modelVersion)
      return selectDevice(device);
    selected.value = device;
    const retired = device.lifecycle === "retired";
    site.sync(device.siteId, device.revision, retired, ownBase);
    secret.sync("", device.revision, retired, ownBase);
  }
  async function updateDevice(change: Record<string, unknown>) {
    if (!selected.value) return;
    const revision = "siteId" in change ? site.revision.value
      : "secret" in change ? secret.revision.value : selected.value.revision;
    await request(devicePath(selected.value.deviceId), "PATCH", { ...change, revision });
    // A successful patch advances the registry by exactly one. Keep this
    // acknowledgement even if the following detail request fails.
    if ("siteId" in change) site.sync(String(change.siteId), revision + 1, true);
    if ("secret" in change || "revoke" in change) secret.sync("", revision + 1, true);
    message.value = "设备已更新";
    await refreshDevice(revision);
    await loadDevices();
  }
  return {
    selected,
    deviceModel,
    siteEdit: site.value,
    nextSecret: secret.value,
    siteConflict,
    secretConflict,
    resetSite,
    resetSecret,
    alarm,
    selectionKey,
    clearSelection,
    selectDevice,
    refreshDevice,
    updateDevice,
  };
}
