import { computed, ref, type Ref } from "vue";
import type { Request } from "../../request";
import type { Device, ModelSummary } from "./types";

export function useDeviceList(request: Request, models: Ref<ModelSummary[]>, message: Ref<string>) {
  const devices = ref<Device[]>([]);
  const site = ref("");
  const product = ref("");
  const csv = ref<File>();
  const csvInput = ref<HTMLInputElement>();
  const productOptions = computed(() => {
    const options = new Map(devices.value.map((d) => [d.productId, d.productId] as const));
    for (const model of [...models.value].reverse()) options.set(model.id, model.label);
    return options;
  });
  // The cursor belongs to the committed filters, not the editable fields.
  const applied = ref({ site: "", product: "", next: "" });
  async function loadDevices(more = false, filter = applied.value) {
    const params = new URLSearchParams({
      site: filter.site,
      product: filter.product,
      after: more ? filter.next : "",
    });
    const page = await request<{ items: Device[]; next: string }>("/devices?" + params);
    devices.value = more ? [...devices.value, ...page.items] : page.items;
    applied.value = { site: filter.site, product: filter.product, next: page.next };
  }
  function applyDeviceFilters(siteId?: string) {
    if (siteId !== undefined) {
      site.value = siteId;
      product.value = "";
    }
    return loadDevices(false, { site: site.value.trim(), product: product.value, next: "" });
  }
  async function importDevices() {
    const file = csv.value;
    if (!file) return;
    await request("/devices/import", "POST", file.slice(0, file.size, "text/csv"));
    csv.value = undefined;
    if (csvInput.value) csvInput.value.value = "";
    message.value = "设备已导入";
    await loadDevices();
  }
  return {
    devices,
    site,
    product,
    productOptions,
    csv,
    csvInput,
    hasNext: computed(() => !!applied.value.next),
    loadDevices,
    applyDeviceFilters,
    importDevices,
  };
}
