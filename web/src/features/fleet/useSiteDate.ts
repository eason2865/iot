import { computed, ref, watch } from "vue";
import { siteDay } from "./insights";

// Only the default follows the site clock. A chosen date (including a
// historical run selected for recalculation) stays fixed across day changes.
export function useSiteDate(zone: () => string | undefined, offsetDays: 0 | 1) {
  const maxDate = ref("");
  const selected = ref<string>();
  const target = computed({
    get: () => selected.value ?? maxDate.value,
    set: (date: string) => { selected.value = date; },
  });

  function refresh() {
    const currentZone = zone();
    if (currentZone) maxDate.value = siteDay(currentZone, offsetDays);
  }

  watch(zone, (currentZone, _, onCleanup) => {
    if (!currentZone) return;
    // Check at minute boundaries, without assuming a 24-hour day or a fixed UTC offset.
    let timer: number;
    function tick() {
      refresh();
      timer = window.setTimeout(tick, 60_000 - Date.now() % 60_000);
    }
    tick();
    window.addEventListener("focus", refresh);
    window.addEventListener("pageshow", refresh);
    document.addEventListener("visibilitychange", refresh);
    onCleanup(() => {
      window.clearTimeout(timer);
      window.removeEventListener("focus", refresh);
      window.removeEventListener("pageshow", refresh);
      document.removeEventListener("visibilitychange", refresh);
    });
  }, { immediate: true });

  // A suspended tab may submit before its timer or focus event fires.
  function submissionDate() {
    refresh();
    return target.value;
  }
  return { target, maxDate, submissionDate };
}
