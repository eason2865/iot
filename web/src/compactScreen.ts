import { nextTick, onUnmounted, ref, type Ref } from "vue";

const phone = window.matchMedia("(max-width: 960px)");

export function useCompactScreen() {
  const compact = ref(phone.matches);
  const update = () => { compact.value = phone.matches; };
  phone.addEventListener("change", update);
  onUnmounted(() => phone.removeEventListener("change", update));
  return compact;
}

// The selected record can be many screens below its list on a phone.
export async function revealDetail(target: Ref<HTMLElement | undefined>) {
  if (!phone.matches) return;
  await nextTick();
  target.value?.focus({ preventScroll: true });
  target.value?.scrollIntoView({ block: "start" });
}
