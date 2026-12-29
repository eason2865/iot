import { can } from "../../permissions";
import { useVersionedDraft } from "../../composables/useVersionedDraft";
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
  const draft = useVersionedDraft<Rule, string>({
    productId: "",
    modelVersion: 0,
    metric: "offline",
    threshold: 0,
    direction: "above",
    durationSeconds: 60,
  }, "");
  const rule = draft.value;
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
    if ((!can(props.grant,'alarm:rule:create') && !can(props.grant,'alarm:rule:update')) || !nextRule.value || listedRule.value || !productId || !metric)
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
      if (!signal.aborted) lookupError.value = awaitingRule.value
        ? tr("提交成功，刷新失败，请重新读取") + " · " + messageOf(error)
        : messageOf(error);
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
  const target = computed(() => JSON.stringify([rule.value.productId, rule.value.modelVersion, rule.value.metric]));
  const awaitingRule = ref(false);
  let editing = "";
  function syncRule(reset = false) {
    if (resolvingRule.value || !rule.value.productId) return;
    const { productId, modelVersion, metric } = rule.value;
    const current = existingRule.value;
    draft.sync({
      productId, modelVersion, metric,
      threshold: current?.threshold ?? selectedMetric.value?.min ?? 0,
      direction: current?.direction ?? "above",
      durationSeconds: current?.durationSeconds ?? 60,
    }, current?.id ?? "", reset || editing !== target.value || awaitingRule.value);
    editing = target.value;
    awaitingRule.value = false;
  }
  // An off-page lookup temporarily has no result. Wait for its authoritative
  // result before touching either the baseline or the user's input.
  watch([target, existingRule, resolvingRule, rules], () => syncRule());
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
    if (draft.conflict.value) throw Error(tr("规则已变更，请核对当前规则和草稿"));
    if (resolvingRule.value || awaitingRule.value) throw Error(tr('正在读取当前规则，请稍后重试'));
    const previous = existingRule.value;
    if (!can(props.grant, previous ? "alarm:rule:update" : "alarm:rule:create")) return false;
    if (previous && !globalThis.confirm(tr('替换当前规则并关闭它的活动告警？历史记录将保留原阈值。')))
      return false;
    await request("/rules", "POST", { ...rule.value, replacesId: previous?.id });
    awaitingRule.value = true;
    return true;
  }
  watch(ruleModel, (model) => {
    if (model && model.id === rule.value.productId && model.version === rule.value.modelVersion) return;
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
    awaitingRule,
    ruleConflict: draft.conflict,
    resetRule: () => syncRule(true),
    lookupError,
    saveRule,
  };
}
