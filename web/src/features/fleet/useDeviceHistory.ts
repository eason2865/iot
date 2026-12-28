import { ref } from "vue";
import type { Request } from "../../request";
import { usePageRequest } from "../../composables/usePageRequest";
import type { Alarm, FleetPoint, Metric, Model } from "./types";

export function useDeviceHistory(request: Request, path: string, model?: Model, alarm?: Alarm) {
  const metric = ref(
    alarm && alarm.rule.metric !== "offline" ? alarm.rule.metric : (model?.metrics[0]?.key ?? ""),
  );
  const interval = ref(24);
  const appliedMetric = ref(metric.value);
  const appliedInterval = ref(interval.value);
  const alarmFocus = ref(alarm ? Date.parse(alarm.openedAt) : undefined);
  const history = ref<{
    points: FleetPoint[];
    bucketMs: number;
    metric: Metric;
    from: string;
    to: string;
    url: string;
  }>();
  const { run, busy: loadingHistory, error: historyError } = usePageRequest();

  function applyHistory() {
    appliedMetric.value = metric.value;
    appliedInterval.value = interval.value;
    alarmFocus.value = undefined;
    return readHistory();
  }

  function readHistory() {
    history.value = undefined;
    return run(async (current, signal) => {
      if (!appliedMetric.value) return;
      const focus = alarmFocus.value;
      const end = focus === undefined ? Date.now() : focus + 15 * 60_000;
      const start = focus === undefined ? end - appliedInterval.value * 3_600_000 : focus - 15 * 60_000;
      const from = new Date(start).toISOString();
      const to = new Date(end).toISOString();
      const params = new URLSearchParams({
        metric: appliedMetric.value,
        from,
        to,
        clock: focus === undefined ? "" : "received",
      });
      const url = path + "/history?" + params;
      const result = await request<{ metric: Metric; points: FleetPoint[]; bucketMs: number }>(url, { signal });
      // Keep the CSV URL and chart bounds tied to the displayed response.
      if (current()) history.value = { ...result, from, to, url };
    });
  }
  return { metric, interval, appliedMetric, applyHistory, alarmFocus, history, historyError, loadingHistory, readHistory };
}
