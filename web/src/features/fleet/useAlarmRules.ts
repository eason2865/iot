import { tr } from "../../i18n.ts";
import { useCursorPage, type CursorPage } from "./cursorPage";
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
  const { items: rules, next: nextRule, load: loadRules } = useCursorPage<Rule>(request, "/rules");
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
    const controller = new AbortController();
    const { signal } = controller;
    onCleanup(() => controller.abort());
    resolved.value = undefined;
    lookupError.value = "";
    if (!query) return;
    try {
      const page = await request<CursorPage<Rule>>("/rules?" + query, { signal });
      if (!signal.aborted) resolved.value = { query, rule: page.items[0] };
    } catch (error) {
      if (!signal.aborted) lookupError.value = messageOf(error);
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
  const thresholdHint = computed(() => {
    const field = selectedMetric.value;
    if (!field || rule.value.metric === "offline") return "";
    const { direction, threshold } = rule.value;
    if (direction === "above" && threshold >= field.max) return tr('高于规则的阈值必须小于 ') + field.max;
    if (direction === "below" && threshold <= field.min) return tr('低于规则的阈值必须大于 ') + field.min;
    return "";
  });
  async function saveRule() {
    if (thresholdHint.value) throw Error(thresholdHint.value);
    if (resolvingRule.value) throw Error(tr('正在读取当前规则，请稍后重试'));
    const previous = existingRule.value;
    if (previous && !globalThis.confirm(tr('替换当前规则并关闭它的活动告警？历史记录将保留原阈值。')))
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
    thresholdHint,
    loadRules,
    chooseRuleModel,
    existingRule,
    resolvingRule,
    lookupError,
    saveRule,
  };
}
