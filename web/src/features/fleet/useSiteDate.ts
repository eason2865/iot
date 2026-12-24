import { computed, ref } from "vue";
import { siteDay } from "./insights";
import { useClock } from "./useClock";

// Only the default follows the site clock. Civil days can be 23 or 25 hours.
export function useSiteDate(zone: () => string | undefined, offsetDays: 0 | 1) {
  const { now, refresh } = useClock(ms => zone() ? ms + 60_000 - ms % 60_000 : undefined);
  const maxDate = computed(() => {
    const currentZone = zone();
    return currentZone ? siteDay(currentZone, offsetDays, now.value) : "";
  });
  const selected = ref<string>();
  const target = computed({
    get: () => selected.value ?? maxDate.value,
    set: (date: string) => { selected.value = date; },
  });
  function submissionDate() {
    refresh();
    return target.value;
  }
  return { target, maxDate, submissionDate };
}
