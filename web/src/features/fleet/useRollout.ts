import { tr } from "../../i18n.ts";
import { computed, ref, shallowRef, type Ref } from "vue";
import type { Request } from "../../request";
import { useCursorPage } from "./cursorPage";
import { createSubmission } from "./submission";
import type { FirmwareEntry, InventoryDevice } from "./ota";
import { finishReads } from "./workspaceActions";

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
  jobId?: string,
) {
  const {
    items: inventory,
    next: nextInventory,
    load: loadInventory,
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
      devices.value = [];
    },
  });
  const picked = computed(() => selected.value?.firmware);
  const eligible = computed(() =>
    inventory.value.filter(
      (d) =>
        picked.value &&
        d.product === picked.value.product &&
        d.hardware === picked.value.hardware &&
        d.version === picked.value.fromVersion,
    ),
  );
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
  );

  async function open(id: string) {
    if (detail.value?.rollout.id !== id) detail.value = undefined;
    detail.value = await request<Detail>("jobs/" + encodeURIComponent(id));
  }
  async function refreshJobs() {
    if (jobId) return open(jobId);
    const id = detail.value?.rollout.id;
    if (!id) return loadJobs();
    await finishReads(loadJobs(), open(id));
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
    if (
      !confirm(
        tr('为所选 ') + devices.value.length + tr(' 台设备分批发布固件 ') + picked.value.version + "？",
      )
    )
      return;
    const { id } = await submit(spec);
    devices.value = [];
    notice.value = tr('发布任务已创建');
    await finishReads(open(id), loadJobs());
  }
  async function control(action: keyof typeof confirmations) {
    const j = detail.value?.rollout;
    if (!j || !confirm(confirmations[action])) return;
    await request("jobs/" + encodeURIComponent(j.id) + "/control", "POST", {
      action,
      revision: j.revision,
    });
    await refreshJobs();
  }

  return {
    jobs,
    detail,
    nextJob,
    nextInventory,
    selection,
    options,
    devices,
    eligible,
    batchSize,
    failureLimit,
    timeout,
    loadInventory,
    loadJobs,
    open,
    refreshJobs,
    create,
    control,
  };
}
