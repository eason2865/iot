import { ref, watch } from "vue";

// Re-evaluate absolute deadlines on resume. A sleeping tab may have missed
// the timer, and a newly selected result may have a different deadline.
export function useClock(next: (now: number) => number | undefined) {
  const now = ref(Date.now());
  const refresh = () => { now.value = Date.now(); };
  watch(() => next(now.value), (deadline, _, onCleanup) => {
    if (deadline === undefined || !Number.isFinite(deadline)) return;
    let timer: number;
    const tick = () => {
      refresh();
      const remaining = deadline - now.value;
      if (remaining > 0) timer = window.setTimeout(tick, Math.min(remaining, 2_147_483_647));
    };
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
  return { now, refresh };
}
