// Regression: no sqlite method may block the JS event loop.
//
// `begin()`, `savepoint()` and the cursor start used to receive the worker's
// reply on the JS thread (`Worker::call`, a plain `recv()`). The worker needs no
// JS to finish, so this never deadlocked the way postgres' `begin()` did — but
// it did freeze the event loop for as long as the worker was busy, which on a
// busy connection is seconds (a 2 s query ahead of `begin()` measured 2151 ms
// of frozen loop), and forever if the worker itself waits on something.
//
// The blocking primitive is gone from the module, so these assertions are about
// the contract that replaced it: the call returns at once, work continues in
// the background, and the event loop keeps ticking.
import { Database } from "./sqlite.aike";

let pass = 0;
let fail = 0;
function assert(cond, msg) {
  if (cond) {
    pass++;
  } else {
    fail++;
    console.error("FAIL:", msg);
  }
}
function withTimeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      setTimeout(() => reject(new Error(`${label}: no result within ${ms}ms`)), ms);
    }),
  ]);
}

const db = new Database(":memory:");
await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
await db.execute("INSERT INTO t VALUES (1, 'a')");

let beats = 0;
const heartbeat = setInterval(() => {
  beats++;
}, 20);

// A statement that keeps the single worker busy for a while.
const HEAVY =
  "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 2000000) " +
  "SELECT count(*) AS n FROM c";

// How many heartbeats elapse while `promise` is pending. A blocking call would
// show 0 for anything longer than one tick.
async function beatsWhile(promise) {
  const start = beats;
  const value = await promise;
  return { value, beats: beats - start };
}

// ── begin() yields while it waits for the worker ──
// It cannot return earlier than the statement ahead of it (one worker, FIFO),
// but it must let the loop run while it waits — that is the whole difference
// from the old blocking `recv`.
const heavy = db.queryOne(HEAVY);
const began = await beatsWhile(db.begin());
const tx = began.value;
assert(began.beats >= 5, `begin() yielded to the event loop while it waited (${began.beats} ticks)`);

// ── savepoint() likewise ──
const heavy2 = tx.queryOne(HEAVY);
const spSaved = await beatsWhile(tx.savepoint());
const sp = spSaved.value;
assert(spSaved.beats >= 5, `savepoint() yielded while it waited (${spSaved.beats} ticks)`);

// ── the cursor is lazy: building it never touches the worker ──
const iter = tx.query("SELECT id, v FROM t ORDER BY id");
const rows = [];
for await (const r of iter) rows.push(r.v);
assert(rows.join(",") === "a", "cursor still delivered the rows");

await withTimeout(sp.release(), 10000, "savepoint release");
await withTimeout(tx.commit(), 10000, "commit");
await withTimeout(heavy, 10000, "heavy query");
await withTimeout(heavy2, 10000, "heavy query in tx");

// Everything settled only after it really ran.
const n = await db.queryOne("SELECT count(*) AS n FROM t");
assert(n.n === 1, "commit kept the row");

// ── a busy connection no longer freezes a different one's begin() ──
const other = new Database(":memory:");
await other.execute("CREATE TABLE u (id INTEGER)");
const heavy3 = db.queryOne(HEAVY);
const tOther = Date.now();
const txOther = await other.begin();
const otherMs = Date.now() - tOther;
assert(otherMs < 300, `begin() on an idle connection stayed immediate (${otherMs} ms)`);
await txOther.rollback();
await withTimeout(heavy3, 10000, "heavy query #3");

// ── a failing BEGIN rejects instead of throwing mid-call ──
// Two connections to one file; the second BEGIN IMMEDIATE must wait for the
// busy timeout. It reports through the Promise, and the loop keeps running.
const path = "/tmp/opencode/sqlq/blocking_regression.db";
const a = new Database(path, { create: true });
const b = new Database(path, { create: true });
await a.execute("CREATE TABLE IF NOT EXISTS t (n INTEGER)");
const txA = await a.begin("immediate");
await txA.execute("INSERT INTO t VALUES (1)");

const busyBeats = beats;
const tBusy = Date.now();
let busyErr = null;
try {
  await b.begin("immediate");
} catch (e) {
  busyErr = String(e);
}
const busyMs = Date.now() - tBusy;
assert(busyErr !== null && busyErr.includes("database is locked"), "BEGIN IMMEDIATE reported the lock: " + busyErr);
assert(beats > busyBeats, "event loop ticked while BEGIN IMMEDIATE waited for the lock");
assert(busyMs >= 4000, `BEGIN IMMEDIATE honoured the busy timeout (${busyMs} ms)`);

await txA.rollback();
a.close();
b.close();
other.close();
clearInterval(heartbeat);
db.close();

console.log(`blocking: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("sqlite blocking regression");
