import { computed, ref, shallowRef, type Ref } from "vue";

// The editable value and the version it was based on move together. Only a
// known local write may advance a sibling field without replacing its draft.
export function useVersionedDraft<T, V extends string | number>(initial: T, version: V) {
  const value = ref(initial) as Ref<T>;
  const baseline = shallowRef(JSON.stringify(initial));
  const revision = shallowRef<V>(version);
  const latest = shallowRef<V>(version);
  const dirty = computed(() => JSON.stringify(value.value) !== baseline.value);
  const conflict = computed(() => revision.value !== latest.value);

  function sync(next: T, current: V, reset = false, ownBase?: V) {
    latest.value = current;
    if (reset || !dirty.value) {
      baseline.value = JSON.stringify(next);
      value.value = next;
      revision.value = current;
    } else if (ownBase === revision.value && typeof ownBase === "number" && current === ownBase + 1) {
      revision.value = current;
    }
  }
  return { value, revision, dirty, conflict, sync };
}
