import { message, tr } from "../../i18n.ts";
import { computed, ref, shallowRef, type Ref } from "vue";
import type { Request } from "../../request";
import { useCursorPage } from "./cursorPage";
import { createSubmission, type Journal } from "./submission";
import type { FirmwareEntry, InventoryDevice } from "./ota";
import { refreshAfterCommit, finishReads, useAction } from "./workspaceActions";

type Job = {
  id: string;
  product: string;
  version: string;
  status: string;
  batch: number;
  revision: number;
  createdAt: string;
  firmwareId: string;
};
type Target = { device: string; batch: number; status: string; detail: string };
type Detail = { rollout: Job; targets: Target[] };

const confirmations = {
  pause: tr('暂停领取新任务？'),
  resume: tr('确认已检查失败原因，继续发布？'),
  cancel: tr('取消未领取的升级？已领取的设备将继续上报结果。'),
};

export function useRollout(
  request: Request,
  releases: Ref<FirmwareEntry[]>,
  notice: Ref<string>,
  journal: Journal,
  signal: AbortSignal,
  jobId?: string,
) {
  const {
    items: inventory,
    next: nextInventory,
    load: readPage,
    reset: resetInventory,
  } = useCursorPage<InventoryDevice>(request, "inventory");
  const { items: jobs, next: nextJob, load: loadJobs } = useCursorPage<Job>(request, "jobs");
  const detail = ref<Detail>();
  const selected = shallowRef<FirmwareEntry>();
  const devices = ref<string[]>([]);
  const batchSize = ref(1);
  const failureLimit = ref(1);
  const timeout = ref(60);
  // A refreshed first page may no longer contain the immutable release in the draft.
  const options = computed(() => {
    const current = selected.value;
    return current && !releases.value.some(r => r.id === current.id)
      ? [current, ...releases.value]
      : releases.value;
  });
  const selection = computed({
    get: () => selected.value?.id ?? "",
    set(id: string) {
      if (id === selected.value?.id) return;
      selected.value = options.value.find(r => r.id === id);
      resetInventory();
      devicePrefix.value = "";
      devices.value = [];
    },
  });
  const picked = computed(() => selected.value?.firmware);
  const devicePrefix = ref("");
  const batchByDevice = computed(() => new Map(devices.value.map((id, index) =>
    [id, Math.floor(index / Math.max(1, batchSize.value)) + 1] as const,
  )));
  function toggleDevice(id: string) {
    if (batchByDevice.value.has(id)) devices.value = devices.value.filter(d => d !== id);
    else devices.value.push(id);
  }
  const { busy: inventoryBusy, failure: inventoryError, run: readInventory } = useAction(signal);
  function loadInventory({ more = false, afterCommit = false } = {}) {
    return readInventory(async () => {
      if (!selection.value) return;
      const read = () => readPage(more, { firmwareId: selection.value, devicePrefix: devicePrefix.value.trim() });
      await (afterCommit ? refreshAfterCommit(read) : read());
    });
  }
  type Spec = {
    firmwareId: string;
    devices: string[];
    batchSize: number;
    failureLimit: number;
    batchTimeoutMinutes: number;
  };
  const submit = createSubmission(
    (draft: Spec) => ({ id: crypto.randomUUID(), ...draft }),
    (body) => request("jobs", "POST", body),
    journal,
  );

  async function open(id: string) {
    if (detail.value?.rollout.id !== id) detail.value = undefined;
    detail.value = await request<Detail>("jobs/" + encodeURIComponent(id));
  }
  async function refreshJobs(afterCommit = false) {
    if (jobId) return open(jobId);
    const id = detail.value?.rollout.id;
    const reads = [loadJobs()];
    if (id) reads.push(open(id));
    // Keep an ordered selection across refreshes while editing a draft.
    if (selection.value && !devices.value.length) reads.push(loadInventory({ afterCommit }));
    await finishReads(...reads);
  }
  async function create() {
    if (!picked.value || !devices.value.length) throw Error(tr('请选择固件及兼容设备'));
    const spec = {
      firmwareId: selection.value,
      devices: devices.value,
      batchSize: batchSize.value,
      failureLimit: failureLimit.value,
      batchTimeoutMinutes: timeout.value,
    };
    if (!confirm(message("ota.rollout.confirm", {
      count: devices.value.length, version: picked.value.version,
    }))) return;
    const { id } = await submit(spec);
    devices.value = [];
    // Discard the old page and cursor even if the post-commit read fails.
    resetInventory();
    notice.value = tr('发布任务已创建');
    await refreshAfterCommit(() => finishReads(open(id), loadJobs(), loadInventory({ afterCommit: true })));
  }
  async function control(action: keyof typeof confirmations) {
    const j = detail.value?.rollout;
    if (!j || !confirm(confirmations[action])) return;
    await request("jobs/" + encodeURIComponent(j.id) + "/control", "POST", {
      action,
      revision: j.revision,
    });
    await refreshAfterCommit(() => refreshJobs(true));
  }

  return {
    jobs,
    detail,
    nextJob,
    nextInventory,
    selection,
    options,
    devices,
    eligible: inventory,
    batchByDevice, toggleDevice, devicePrefix,
    batchSize,
    failureLimit,
    timeout,
    inventoryBusy, inventoryError, loadInventory,
    loadJobs,
    open,
    refreshJobs,
    create,
    control,
  };
}
