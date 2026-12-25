import assert from "node:assert/strict";
import test from "node:test";
import { useAlarmList } from "../src/features/fleet/alarmList.ts";

for (const [initialPages, refreshPages] of [[1, 1], [3, 2]]) {
  test(`refresh with 5,000 new alarms reads ${refreshPages} list page(s) after loading ${initialPages}`, async () => {
    let newest = 50 * initialPages;
    const requests = [];
    const list = useAlarmList(async path => {
      requests.push(path);
      if (path === "/alarms/1") return { id: "1", note: "现场已确认" };
      const before = new URL(path, "http://localhost").searchParams.get("before");
      const first = before ? Number(before) - 1 : newest;
      const items = Array.from({ length: Math.min(first, 50) }, (_, i) => ({ id: String(first - i) }));
      return { items, next: first > 50 ? items.at(-1).id : "" };
    });

    await list.loadAlarms();
    while (list.nextAlarm.value) await list.loadAlarms(true);
    list.openedAlarm.value = list.alarms.value.at(-1);
    newest += 5000;
    requests.length = 0;
    await list.refreshLoadedAlarms();

    assert.equal(requests.filter(path => !path.startsWith("/alarms/")).length, refreshPages);
    assert.equal(requests.filter(path => path === "/alarms/1").length, 1);
    assert.deepEqual(list.openedAlarm.value, { id: "1", note: "现场已确认" });
    assert.equal(list.alarms.value.length, refreshPages * 50);
    const cursor = newest - refreshPages * 50 + 1;
    assert.equal(list.nextAlarm.value, String(cursor));

    await list.loadAlarms(true);
    assert.equal(requests.at(-1), "/alarms?before=" + cursor);
    assert.deepEqual(list.alarms.value.map(item => item.id),
      Array.from({ length: (refreshPages + 1) * 50 }, (_, i) => String(newest - i)));
  });
}
