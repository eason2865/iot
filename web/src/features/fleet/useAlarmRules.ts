import { computed, ref, watch } from "vue";
import type { Request } from "../../request";
import { messageOf, type Grant } from "../../workspace";
import type { Model, ModelSummary, Rule } from "./types";
import { modelKey } from "./modelCatalog";

export function useAlarmRules(props: {
  request: Request;
  grant: Grant;
  models: ModelSummary[];
  definition: (id: string, version: number) => Promise<Model>;
}) {
  const { request } = props;
  type RulePage = { items: Rule[]; next: string };
  const rules = ref<Rule[]>([]);
  const nextRule = ref("");
  async function loadRules(more = false) {
    const page = await request<RulePage>("/rules" + (more ? "?after=" + nextRule.value : ""));
    rules.value = more ? [...rules.value, ...page.items] : page.items;
    nextRule.value = page.next;
  }
  const rule = ref<Rule>({
    productId: "",
    modelVersion: 0,
    metric: "offline",
    threshold: 0,
    direction: "above",
    durationSeconds: 60,
  });
  const ruleModelKey = ref("");
  const ruleModel = ref<Model>();

  async function chooseRuleModel(key: string) {
    const selected = props.models.find((m) => modelKey(m) === key);
    ruleModel.value = selected ? await props.definition(selected.id, selected.version) : undefined;
    ruleModelKey.value = key;
  }

  const listedRule = computed(() =>
    rules.value.find(
      (r) =>
        r.productId === rule.value.productId &&
        r.modelVersion === rule.value.modelVersion &&
        r.metric === rule.value.metric,
    ),
  );
  // The selected metric may already have a rule beyond the visible list page.
  const lookup = computed(() => {
    const { productId, modelVersion, metric } = rule.value;
    if (!props.grant.write || !nextRule.value || listedRule.value || !productId || !metric)
      return "";
    return new URLSearchParams({
      productId,
      modelVersion: String(modelVersion),
      metric,
    }).toString();
  });
  const resolved = ref<{ query: string; rule?: Rule }>();
  const lookupError = ref("");
  watch([lookup, rules], async ([query], _, onCleanup) => {
    let current = true;
    onCleanup(() => {
      current = false;
    });
    resolved.value = undefined;
    lookupError.value = "";
    if (!query) return;
    try {
      const page = await request<RulePage>("/rules?" + query);
      if (current) resolved.value = { query, rule: page.items[0] };
    } catch (error) {
      if (current) lookupError.value = messageOf(error);
    }
  });
  const resolvingRule = computed(() => !!lookup.value && resolved.value?.query !== lookup.value);
  const existingRule = computed(
    () =>
      listedRule.value ??
      (lookup.value && resolved.value?.query === lookup.value ? resolved.value.rule : undefined),
  );
  const selectedMetric = computed(() =>
    ruleModel.value?.metrics.find((m) => m.key === rule.value.metric),
  );
  watch(
    [
      () => rule.value.productId,
      () => rule.value.modelVersion,
      () => rule.value.metric,
      () => existingRule.value?.id,
    ],
    () => {
      const current = existingRule.value;
      rule.value.direction = current?.direction ?? "above";
      rule.value.durationSeconds = current?.durationSeconds ?? 60;
      rule.value.threshold = current?.threshold ?? selectedMetric.value?.min ?? 0;
    },
  );
  async function saveRule() {
    if (resolvingRule.value) throw Error("正在读取当前规则，请稍后重试");
    const previous = existingRule.value;
    if (previous && !globalThis.confirm("替换当前规则并关闭它的活动告警？历史记录将保留原阈值。"))
      return false;
    await request("/rules", "POST", { ...rule.value, replacesId: previous?.id });
    return true;
  }
  watch(ruleModel, (model) => {
    rule.value.productId = model?.id ?? "";
    rule.value.modelVersion = model?.version ?? 0;
    const field = model?.metrics[0];
    rule.value.metric = field?.key ?? "offline";
  });

  return {
    rules,
    nextRule,
    rule,
    ruleModelKey,
    ruleModel,
    selectedMetric,
    loadRules,
    chooseRuleModel,
    existingRule,
    resolvingRule,
    lookupError,
    saveRule,
  };
}
