import { tr } from "../../i18n.ts";
import { useCursorPage } from "./cursorPage";
import { computed, ref, type Ref } from "vue";
import type { Request } from "../../request";
import type { Device, ModelSummary } from "./types";

export function useDeviceList(request: Request, models: Ref<ModelSummary[]>, message: Ref<string>) {
  const { items: devices, next, load: loadDevices } = useCursorPage<Device>(request, "/devices", {
    site: "",
    product: "",
  });
  const site = ref("");
  const product = ref("");
  const csv = ref<File>();
  const csvInput = ref<HTMLInputElement>();
  const productOptions = computed(() => {
    const options = new Map(devices.value.map((d) => [d.productId, d.productId] as const));
    for (const model of [...models.value].reverse()) options.set(model.id, model.label);
    return options;
  });
  function applyDeviceFilters(siteId?: string) {
    if (siteId !== undefined) {
      site.value = siteId;
      product.value = "";
    }
    return loadDevices(false, { site: site.value.trim(), product: product.value });
  }
  async function importDevices() {
    const file = csv.value;
    if (!file) return;
    await request("/devices/import", "POST", file.slice(0, file.size, "text/csv"));
    csv.value = undefined;
    if (csvInput.value) csvInput.value.value = "";
    message.value = tr('设备已导入');
    await loadDevices();
  }
  return {
    devices,
    site,
    product,
    productOptions,
    csv,
    csvInput,
    hasNext: computed(() => !!next.value),
    loadDevices,
    applyDeviceFilters,
    importDevices,
  };
}
