// A savepoint created on a *queued* block must belong to that block.
//
// `savepoint()` used to push `SAVEPOINT` straight at the connection, bypassing
// the queue: on a queued block it landed in the *previous* transaction, so a
// later `sv.rollback()` reported `no such savepoint` (and worse, rolled back
// someone else's work). Now every statement of a block, savepoints included,
// waits in the block's own buffer and replays on promotion.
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
function eq(a, b, msg) {
  const sa = JSON.stringify(a),
    sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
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

const a = await db.begin();
await a.execute("INSERT INTO t VALUES (1, 'a-kept')");

// b queues behind a. Its work runs in the background — waiting for it here
// would deadlock on ourselves, since only this script can end a.
let ran = false;
const bWork = (async () => {
  const b = await withTimeout(db.begin(), 5000, "queued begin");
  const sp = await withTimeout(b.savepoint(), 5000, "queued savepoint");
  await b.execute("INSERT INTO t VALUES (2, 'b-rolled-back')");
  await withTimeout(sp.rollback(), 5000, "queued savepoint rollback");
  await b.execute("INSERT INTO t VALUES (3, 'b-kept')");
  await withTimeout(b.commit(), 5000, "commit of the promoted block");
  ran = true;
})();

// Give b every chance to (wrongly) run while a still owns the connection.
await Aike.sleep(150);
const during = await a.queryOne("SELECT count(*) AS n FROM t");
eq(during.n, 1, "b has not run while a is active");

await a.commit(); // promotes b
await withTimeout(bWork, 10000, "b after promotion");
assert(ran, "queued block completed");

// a's row is untouched; b's savepoint undid only b's own insert, before the
// insert that followed it.
const rows = [];
for await (const r of db.query("SELECT id, v FROM t ORDER BY id")) rows.push(r.v);
eq(rows.join(","), "a-kept,b-kept", "the savepoint belonged to b, not to a");

db.close();

console.log(`queued_savepoint: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("queued savepoint regression");
