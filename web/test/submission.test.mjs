import assert from "node:assert/strict";
import test from "node:test";
import { createSubmission, forget } from "../src/features/fleet/submission.ts";

function memory() {
  let data = [];
  return { read: () => data, write: entries => { data = entries; } };
}

test("uncertain A survives B and a conflict only retires its own draft", async () => {
  const attempts = [];
  let seq = 0, status = 503;
  const send = createSubmission(
    draft => ({ ...draft, id: ++seq }),
    async body => {
      attempts.push(body.id);
      if (status) throw Object.assign(Error("response lost"), { status });
    },
    memory(),
  );
  const a = { devices: ["a"] }, b = { devices: ["b"] };
  await assert.rejects(send(a));
  await assert.rejects(send(b));
  status = 409;
  await assert.rejects(send(a));
  status = 0;
  await send(b);
  await send(a);
  await send(a);
  assert.deepEqual(attempts, [1, 2, 1, 2, 3, 4]);
});

test("expired uncertain drafts require explicit confirmation before replacing their ID", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 1 });
  let seq = 0;
  const submit = createSubmission(a => ({...a, id: ++seq}), async ({id}) => {
    if (id === 1) throw Error("offline");
  }, memory());
  await assert.rejects(submit({}));
  t.mock.timers.tick(86_400_000);
  globalThis.confirm = () => false;
  t.after(() => { delete globalThis.confirm; });
  await assert.rejects(submit({}));
  assert.equal(seq, 1);
  globalThis.confirm = () => true;
  assert.equal((await submit({})).id, 2);
});

test("a full draft cache blocks new requests without losing the oldest retry key", async () => {
  let next = 0, offline = true;
  const journal = memory();
  const submit = createSubmission(draft => ({...draft, id: ++next}), async () => {
    if (offline) throw Error("offline");
  }, journal);
  for (let n = 0; n < 32; n++) await assert.rejects(submit({n}), /offline/);
  offline = false;
  await assert.rejects(submit({n: 32}));
  forget(journal, journal.read()[1]);
  assert.equal((await submit({n: 32})).id, 33);
  assert.equal((await submit({n: 0})).id, 1);
});

test("reload reuses the same ID for reordered properties but keeps OTA device order", async () => {
  let saved = "[]", id = 0;
  const journal = { read: () => JSON.parse(saved), write: rows => { saved = JSON.stringify(rows); } };
  const make = () => createSubmission(
    draft => ({...draft, id: String(++id)}),
    async () => { throw Error("offline"); }, journal,
  );
  const devices = ["first", "second"];
  await assert.rejects(make()({devices, scenario: {reservePct: 20, shutdownHour: 18}}), /offline/);
  assert.doesNotMatch(saved, /reservePct|first|shutdownHour/);
  const retry = make();
  await assert.rejects(retry({scenario: {shutdownHour: 18, reservePct: 20}, devices}), /offline/);
  assert.equal(id, 1);
  await assert.rejects(retry({devices: devices.reverse(), scenario: {reservePct: 20, shutdownHour: 18}}), /offline/);
  assert.equal(id, 2);
});

test("session storage must succeed before sending, but cleanup cannot undo a commit", async () => {
  for (const failure of ["save", "read", "remove"]) {
    const journal = memory();
    const { read, write } = journal;
    let sent = 0, warned = 0;
    journal.read = () => {
      if (sent && failure === "read") throw Error("storage unavailable");
      return read();
    };
    journal.write = entries => {
      if (failure === "save" || (!entries.length && failure === "remove")) throw Error("storage unavailable");
      write(entries);
    };
    journal.cleanupFailed = () => { warned++; };
    const submit = createSubmission(draft => ({ ...draft, id: "id" }), async () => { sent++; }, journal);
    if (failure === "save") {
      await assert.rejects(submit({}), /storage unavailable/);
      assert.equal(sent, 0);
      assert.equal(warned, 0);
    } else {
      assert.deepEqual(await submit({}), { id: "id" });
      assert.equal(sent, 1);
      assert.equal(warned, failure === "read" ? 1 : 0);
      if (failure === "remove") assert.equal(read()[0].confirmed, true);
      assert.equal(read()[0].id, "id");
    }
  }
});

test("failure to remove a rejected attempt preserves the server error", async () => {
  const journal = memory();
  const write = journal.write;
  journal.write = entries => {
    if (!entries.length) throw Error("cleanup");
    write(entries);
  };
  const conflict = Object.assign(Error("conflict"), { status: 409 });
  const submit = createSubmission(draft => ({ ...draft, id: "id" }), async () => { throw conflict; }, journal);
  await assert.rejects(submit({}), err => err === conflict);
});

test("confirmed draft with failed cleanup requires consent and durable replacement before a new POST", async t => {
  const journal = memory(), attempts = [];
  const write = journal.write;
  let sequence = 0, blocked = false;
  journal.write = rows => {
    if (blocked || !rows.length) throw Error("storage unavailable");
    write(rows);
  };
  const submit = () => createSubmission(
    draft => ({ ...draft, id: String(++sequence) }),
    async body => { attempts.push(body.id); }, journal,
  );
  await submit()({});
  assert.equal(journal.read()[0].confirmed, true);
  globalThis.confirm = () => false;
  t.after(() => { delete globalThis.confirm; });
  await assert.rejects(submit()({}));
  assert.deepEqual(attempts, ["1"]);
  globalThis.confirm = () => true;
  blocked = true;
  await assert.rejects(submit()({}), /storage unavailable/);
  assert.equal(journal.read()[0].id, "1");
  blocked = false;
  await submit()({});
  assert.deepEqual(attempts, ["1", "3"]);
});

test("leaving a view stops preparation and UI writes but settles issued requests", async () => {
  for (const phase of ["prepare", "success", "uncertain"]) {
    const controller = new AbortController();
    const journal = { ...memory(), signal: controller.signal };
    let sent = false;
    const submit = createSubmission(
      async draft => {
        if (phase === "prepare") controller.abort();
        return { ...draft, id: "one" };
      },
      async () => {
        sent = true;
        controller.abort();
        if (phase === "uncertain") throw Error("offline");
        return "committed";
      },
      journal,
      () => assert.fail("updated a detached view"),
    );
    await assert.rejects(submit({}), phase === "uncertain" ? /offline/ : { name: "AbortError" });
    assert.equal(sent, phase !== "prepare");
    assert.deepEqual(journal.read().map(a => a.id), phase === "uncertain" ? ["one"] : []);
  }
});
