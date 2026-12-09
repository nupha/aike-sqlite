// Mutation probe for the slot migration: the failure paths that used to rely on
// the reply channel's `Disconnected`. Everything here must settle, never hang.
import { Database } from "./sqlite.aike";

let pass = 0;
let fail = 0;
function eq(a, b, msg) {
  const sa = JSON.stringify(a), sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}
async function asyncTest(name, fn) {
  try {
    await fn();
    console.log("PASS " + name);
    pass++;
  } catch (e) {
    console.log("FAIL " + name + "  (" + e + ")");
    fail++;
  }
}
const tick = () => new Promise((r) => setTimeout(r, 20));

// A Promise nobody awaits must not keep the loop alive forever, and must not
// hang if its producer disappears. `KeepAlive::Always` means a *pending* job
// holds the loop, so the real assertion is that it settles at all.
await asyncTest("unawaited promise still settles", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER)");
  let settled = null;
  db.execute("INSERT INTO t VALUES (1)").then(
    () => (settled = "resolved"),
    () => (settled = "rejected"),
  );
  for (let i = 0; i < 50 && settled === null; i++) await tick();
  eq(settled, "resolved", "settled without an awaiting caller");
  db.close();
});

// Closing the DB while a cursor is mid-flight: the cursor's next() must reject
// rather than wait for a worker that is gone.
await asyncTest("in-flight cursor rejects after close", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER)");
  for (let i = 0; i < 200; i++) await db.execute("INSERT INTO t VALUES (?)", i);

  const iter = db.query("SELECT id FROM t");
  const first = await iter[Symbol.asyncIterator]().next();
  eq(first.done, false, "first row arrives");

  db.close();
  let err = null;
  try {
    for await (const _ of iter) { /* drain */ }
  } catch (e) {
    err = String(e);
  }
  eq(err !== null, true, "cursor ends by rejecting, not hanging: " + err);
});

// A worker that dies with jobs queued: every caller settles. Simulated by
// opening a file-backed DB read-only and then removing the directory is not
// portable here, so instead assert the generic contract: many concurrent
// callers all settle exactly once with either a value or an error.
await asyncTest("concurrent callers each settle exactly once", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
  const results = await Promise.allSettled(
    Array.from({ length: 64 }, (_, i) =>
      db.execute("INSERT INTO t VALUES (?, ?)", i, "v" + i),
    ),
  );
  const ok = results.filter((r) => r.status === "fulfilled").length;
  eq(ok, 64, "every queued statement settled with a value");
  const count = await db.queryOne("SELECT COUNT(*) AS c FROM t");
  eq(count.c, 64, "all rows landed");
  db.close();
});

// A rejected statement must reject its own caller only.
await asyncTest("one failing statement rejects only its caller", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  const dup = db.execute("INSERT INTO t VALUES (1)").then(
    () => "resolved",
    (e) => "rejected:" + e,
  );
  const good = db.execute("INSERT INTO t VALUES (2)").then(
    () => "resolved",
    (e) => "rejected:" + e,
  );
  eq((await dup).startsWith("rejected:"), true, "duplicate rejects: " + (await dup));
  eq((await good), "resolved", "following statement unaffected");
  db.close();
});

console.log((fail === 0 ? "ALL PASS" : "FAILURES") + ` (${pass} passed, ${fail} failed)`);
if (fail) process.exit(1);
