import { ref } from "vue";
import type { Request } from "../../request";
import type { Model, ModelSummary } from "./types";

export function modelLabelFor(models: ModelSummary[], id: string, version?: number) {
  return models.find(m => m.id === id && (version === undefined || m.version === version))?.label ?? id;
}

export const modelKey = (m: ModelSummary) => m.id + "@" + m.version;
export const modelVersionPath = (id: string, version: number) => "/models/" + encodeURIComponent(id) + "/versions/" + version;

type Page = {items: ModelSummary[]; hasMore: boolean};

export function useModelCatalog(request: Request) {
  const models = ref<ModelSummary[]>([]);
  const hasMore = ref(false);
  const definitions = new Map<string, Model>();
  let loaded = false;
  let pending: Promise<void> | undefined;

  function loadPage(last?: ModelSummary) {
    if (pending) return pending;
    const query = last ? "?" + new URLSearchParams({afterProduct: last.id, afterVersion: String(last.version)}) : "";
    pending = request<Page>("/models" + query).then(page => {
      models.value = last ? [...models.value, ...page.items] : page.items;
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
    const model = await request<Model>(modelVersionPath(id, version));
    definitions.set(key, model);
    return model;
  }

  // POST is idempotent for an identical definition at the same version.
  // Keep the original version across unknown outcomes, including a lost response.
  let publication: { fingerprint: string; body: Model } | undefined;
  async function publish(model: Omit<Model, "version">) {
    const fingerprint = JSON.stringify(model);
    if (publication?.fingerprint !== fingerprint) {
      const page = await request<Page>("/models?" + new URLSearchParams({ product: model.id }));
      const version = (page.items[0]?.version ?? 0) + 1;
      publication = { fingerprint, body: { ...model, version } };
    }
    const { body } = publication;
    try {
      await request("/models", "POST", body);
    } catch (error) {
      // A definitive conflict ends this attempt. Only a new user action
      // can choose another version, never auto-increment during recovery.
      if (error instanceof Error && "status" in error && error.status === 409) publication = undefined;
      throw error;
    }
    publication = undefined;
    return body.version;
  }

  return {models, hasMore, ensureModels, loadMore, refreshModels: () => loadPage(), publish, definition};
}
