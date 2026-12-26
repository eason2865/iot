import { useVersionedDraft } from "./useVersionedDraft";
import { tr } from "../../i18n.ts";
import { refreshAfterCommit, submitWrite } from "./workspaceActions";
import { ref } from "vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../usePageRequest";
import type { AccessProfile } from "../devices/accessProfile";
import type { Shadow } from "./types";

export function useDeviceShadow(api: Request, request: Request, tenant: string, path: string) {
  const accessPath = "/tenants/" + encodeURIComponent(tenant) + path + "/access";
  const shadowPath = path + "/shadow";
  const access = ref<AccessProfile>();
  const shadow = ref<Shadow>();
  const draft = useVersionedDraft<number, number>(60, 0);
  const desiredSeconds = draft.value;
  const awaitingShadow = ref(false);
  const { run, guard, busy: loadingConfig, error: configError } = usePageRequest();

  function useLatestShadow() {
    draft.sync(shadow.value?.desired.reportIntervalSeconds ?? 60, shadow.value?.version ?? 0, true);
    awaitingShadow.value = false;
  }
  function loadDeviceConfig() {
    return run(async (current, signal) => {
      const profile = await api<AccessProfile>(accessPath, { signal });
      if (!current()) return;
      const latest = profile.protocol === "mqtt" ? await request<Shadow>(shadowPath, { signal }) : undefined;
      if (!current()) return;
      access.value = profile;
      shadow.value = latest;
      if (!latest || awaitingShadow.value) useLatestShadow();
      else draft.sync(latest.desired.reportIntervalSeconds ?? 60, latest.version);
    });
  }
  async function saveAccess(profile: AccessProfile) {
    const current = guard();
    await submitWrite(() => api(accessPath, "PUT", profile));
    if (current()) await loadDeviceConfig();
    return tr('接入配置已保存');
  }
  async function saveShadow() {
    if (!shadow.value || awaitingShadow.value) throw Error(tr('请先读取设备影子'));
    await request(shadowPath, "PUT", {
      version: draft.revision.value,
      settings: { reportIntervalSeconds: desiredSeconds.value },
    });
    awaitingShadow.value = true;
    await refreshAfterCommit(async () => {
      shadow.value = await request<Shadow>(shadowPath);
      useLatestShadow();
    });
    return shadow.value.inSync ? tr('设备已同步') : tr('期望配置已保存，等待设备回报');
  }
  return {
    access,
    shadow,
    shadowConflict: draft.conflict,
    awaitingShadow,
    desiredSeconds,
    loadingConfig,
    configError,
    loadDeviceConfig,
    saveAccess,
    saveShadow,
    useLatestShadow,
  };
}
