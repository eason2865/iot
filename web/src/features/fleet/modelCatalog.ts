import { tr } from "../../i18n.ts";
import { ref } from "vue";
import { createSubmission, type Journal } from "./submission.ts";
import type { Request } from "../../request";
import type { Model, ModelSummary } from "./types";

// Only built-in templates have translated labels. Tenant labels are data.
const templates = new Set(["energy-storage", "virtual-power-plant", "connected-vehicle"]);

export function displayModel(model: Model): Model {
  if (model.version !== 1 || !templates.has(model.id)) return model;
  return {...model, label: tr(model.label), metrics: model.metrics.map(m => ({...m, label: tr(m.label)}))};
}

function displaySummary(model: ModelSummary): ModelSummary {
  if (model.version !== 1 || !templates.has(model.id)) return model;
  const entries = Object.entries(model.metricLabels ?? {}).map(([key, label]) => [key, tr(label)]);
  return {...model, label: tr(model.label), metricLabels: Object.fromEntries(entries)};
}

export function modelLabelFor(models: ModelSummary[], id: string, version?: number) {
  return models.find(m => m.id === id && (version === undefined || m.version === version))?.label ?? id;
}

export const modelKey = (m: ModelSummary) => m.id + "@" + m.version;
export const modelVersionPath = (id: string, version: number) => "/models/" + encodeURIComponent(id) + "/versions/" + version;

type Page = {items: ModelSummary[]; hasMore: boolean};

export function useModelCatalog(request: Request, journal: Journal) {
  const models = ref<ModelSummary[]>([]);
  const hasMore = ref(false);
  const definitions = new Map<string, Model>();
  let loaded = false;
  let pending: Promise<void> | undefined;

  function loadPage(last?: ModelSummary) {
    if (pending) return pending;
    const query = last ? "?" + new URLSearchParams({afterProduct: last.id, afterVersion: String(last.version)}) : "";
    pending = request<Page>("/models" + query).then(page => {
      const items = page.items.map(displaySummary);
      models.value = last ? [...models.value, ...items] : items;
      hasMore.value = page.hasMore;
      loaded = true;
    }).finally(() => { pending = undefined; });
    return pending;
  }

  function ensureModels() {
    return pending ?? (loaded ? Promise.resolve() : loadPage());
  }

  function loadMore() {
    return hasMore.value ? loadPage(models.value.at(-1)) : Promise.resolve();
  }

  async function definition(id: string, version: number) {
    const key = id + "@" + version;
    const cached = definitions.get(key);
    if (cached) return cached;
    const model = displayModel(await request<Model>(modelVersionPath(id, version)));
    definitions.set(key, model);
    return model;
  }

  const submit = createSubmission(
    async (draft: Omit<Model, "version">) => {
      const page = await request<Page>("/models?" + new URLSearchParams({ product: draft.id }));
      return { ...draft, version: (page.items[0]?.version ?? 0) + 1 };
    },
    body => request("/models", "POST", body),
    journal,
  );
  async function publish(model: Omit<Model, "version">) {
    return (await submit(model)).version;
  }

  return {models, hasMore, ensureModels, loadMore, refreshModels: () => loadPage(), publish, definition};
}
