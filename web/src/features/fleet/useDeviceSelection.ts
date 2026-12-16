import { tr } from "../../i18n.ts";
import { computed, ref, type Ref } from "vue";
import type { Request } from "../../request";
import type { Alarm, Device, Model } from "./types";
import { finishReads } from "./workspaceActions";

type RegistryChange = { siteId: string } | { secret: string } | { lifecycle: string } | { revoke: true };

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
  async function refreshDevice() {
    const previous = selected.value;
    if (!previous) return;
    const device = await request<Device>(devicePath(previous.deviceId));
    if (device.revision < previous.revision) return;
    if (device.productId !== previous.productId || device.modelVersion !== previous.modelVersion)
      return selectDevice(device);
    selected.value = device;
    const retired = device.lifecycle === "retired";
    site.sync(device.siteId, device.revision, retired);
    secret.sync("", device.revision, retired);
  }
  async function updateDevice(change: RegistryChange) {
    const current = selected.value;
    if (!current) return;
    const revision = "siteId" in change ? site.revision.value
      : "secret" in change ? secret.revision.value : current.revision;
    await request(devicePath(current.deviceId), "PATCH", { ...change, revision });

    // Only the PATCH confirms our own revision. A later GET may fail or
    // already include another operator's changes. Never copy a secret into Device.
    const updated = { ...current, revision: revision + 1 };
    if ("siteId" in change) updated.siteId = change.siteId;
    if ("lifecycle" in change) updated.lifecycle = change.lifecycle;
    const retired = updated.lifecycle === "retired";
    if ("secret" in change) updated.revoked = false;
    if ("revoke" in change || retired) updated.revoked = true;
    if (updated.revoked || updated.lifecycle !== "active") updated.lastSeenAt = undefined;
    selected.value = updated;
    site.sync(updated.siteId, updated.revision, retired || "siteId" in change, revision);
    secret.sync("", updated.revision, retired || "secret" in change || "revoke" in change, revision);
    message.value = tr('设备已更新');
    await finishReads(refreshDevice(), loadDevices());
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
