import assert from "node:assert/strict";
import test from "node:test";
import { createSubmission } from "../src/features/fleet/submission.ts";

test("uncertain A survives B and a conflict only retires its own draft", async () => {
  const attempts = [];
  let seq = 0, status = 503;
  const send = createSubmission(
    draft => ({ ...draft, id: ++seq }),
    async body => {
      attempts.push(body.id);
      if (status) throw Object.assign(Error("response lost"), { status });
    },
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
  const submit = createSubmission(() => ++seq, async id => {
    if (id === 1) throw Error("offline");
  });
  await assert.rejects(submit("a"));
  t.mock.timers.tick(86_400_000);
  globalThis.confirm = () => false;
  t.after(() => { delete globalThis.confirm; });
  await assert.rejects(submit("a"));
  assert.equal(seq, 1);
  globalThis.confirm = () => true;
  assert.equal(await submit("a"), 2);
});

test("a full draft cache blocks new requests without losing the oldest retry key", async () => {
  let next = 0, offline = true;
  const submit = createSubmission(() => ++next, async () => {
    if (offline) throw Error("offline");
  });
  for (let n = 0; n < 32; n++) await assert.rejects(submit(n), /offline/);
  offline = false;
  await assert.rejects(submit(32));
  assert.equal(await submit(0), 1);
  assert.equal(await submit(32), 33);
});
