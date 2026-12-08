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
    openedAlarm.value = updated;
    alarms.value = alarms.value.map(item => item.id === updated.id ? updated : item);
  }

  async function refreshLoadedAlarms() {
    const oldest = alarms.value[alarms.value.length - 1]?.id;
    const refreshed: Alarm[] = [];
    let before = 0;
    do {
      const page = await readPage(before);
      refreshed.push(...page.items);
      before = page.next;
    } while (oldest && before > oldest);
    alarms.value = refreshed;
    nextAlarm.value = before;
    await refreshOpenedAlarm();
  }

  return { alarms, nextAlarm, openedAlarm, loadAlarms, refreshOpenedAlarm, refreshLoadedAlarms };
}
