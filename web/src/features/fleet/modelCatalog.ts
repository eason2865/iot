import { ref } from "vue";
import type { Model, ModelSummary } from "./types";

export const modelKey = (m: ModelSummary) => m.id + "@" + m.version;

export const modelVersionPath = (id: string, version: number) => "/models/" + encodeURIComponent(id) + "/versions/" + version;

export function useModelCatalog(request: <T>(path: string) => Promise<T>) {
  const models = ref<ModelSummary[]>([]);
  const definitions = ref<Record<string, Model>>({});

  let revision = 0;
  async function loadModels() {
    const current = ++revision;
    const summaries: ModelSummary[] = [];
    let query = "";
    for (;;) {
      const page = await request<{items: ModelSummary[]; hasMore: boolean}>("/models" + query);
      summaries.push(...page.items);
      if (!page.hasMore) break;
      const last = page.items[page.items.length - 1];
      query = "?" + new URLSearchParams({afterProduct: last.id, afterVersion: String(last.version)});
    }
    if (current === revision) models.value = summaries;
  }

  async function definition(id: string, version: number) {
    const key = id + "@" + version;
    if (!definitions.value[key]) {
      definitions.value[key] = await request<Model>(modelVersionPath(id, version));
    }
    return definitions.value[key];
  }

  return {models, loadModels, definition};
}
