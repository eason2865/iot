import { ref } from "vue";
import type { Alarm } from "./types";

type AlarmPage = { items: Alarm[]; next: number };

export function useAlarmList(request: <T>(path: string) => Promise<T>) {
  const alarms = ref<Alarm[]>([]);
  const nextAlarm = ref(0);
  const openedAlarm = ref<Alarm>();

  const readPage = (before: number) =>
    request<AlarmPage>("/alarms" + (before ? "?before=" + before : ""));

  async function loadAlarms(more = false) {
    const page = await readPage(more ? nextAlarm.value : 0);
    alarms.value = more ? [...alarms.value, ...page.items] : page.items;
    nextAlarm.value = page.next;
  }

  async function refreshOpenedAlarm() {
    if (!openedAlarm.value) return;
    const updated = await request<Alarm>("/alarms/" + openedAlarm.value.id);
    if (openedAlarm.value?.id === updated.id) openedAlarm.value = updated;
    alarms.value = alarms.value.map(item => item.id === updated.id ? updated : item);
  }

  async function refreshLoadedAlarms() {
    const previousCount = alarms.value.length;
    let { items, next } = await readPage(0);
    if (next && previousCount > items.length) {
      const second = await readPage(next);
      items = [...items, ...second.items];
      next = second.next;
    }
    alarms.value = items;
    nextAlarm.value = next;
    if (!openedAlarm.value) return;
    const selected = items.find(item => item.id === openedAlarm.value?.id);
    if (selected) openedAlarm.value = selected;
    else await refreshOpenedAlarm();
  }

  return { alarms, nextAlarm, openedAlarm, loadAlarms, refreshOpenedAlarm, refreshLoadedAlarms };
}
