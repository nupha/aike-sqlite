import { Database } from "./sqlite.aike";

// deferred_tx.mjs — a statement queued behind another transaction must settle
// only when it actually runs.
//
// The worker used to reply the moment it stashed a statement in a queued block,
// handing the caller `changes: 0` / `null` the database never produced, and the
// replay (which drops its result) swallowed that statement's real error. Every
// case below pins the fixed contract:
//   - tx.execute / tx.queryOne stay pending until the block is promoted,
//     then settle with the real changes / row — and while they wait, neither
//     has executed (a reader outside the block sees nothing);
//   - an error discovered at replay rejects the caller's promise;
//   - tx.query (a synchronous cursor) refuses instead of blocking the JS
//     thread until a promotion that only that thread could trigger;
//   - db.close() settles buffered callers instead of leaving them pending;
//   - autocommit statements (bare db.execute/query/queryOne) are refused while
//     a transaction owns the connection: they used to run inside it and then
//     vanish with that transaction's rollback;
//   - non-queued statements settle only after they ran: once execute /
//     queryOne / query resolve, the effect is visible and the rows are real.

let pass = 0;
let fail = 0;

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
function eq(a, b, msg) {
  const sa = JSON.stringify(a),
    sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}
// Let the worker answer anything it is going to answer early.
const tick = () => new Promise((r) => setTimeout(r, 50));

// ── 1. queued execute: pending until promotion, then the real changes ──
await asyncTest("queued execute settles only after promotion", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const a = await db.begin();
  await a.execute("INSERT INTO t VALUES (0)");

  const b = await db.begin(); // a is still open → b is queued
  let settled = false;
  const p = b.execute("INSERT INTO t VALUES (1)").then((r) => {
    settled = true;
    return r;
  });

  await tick();
  eq(settled, false, "must not settle while queued");
  // …and it must not have run either: the active block's own read (autocommit
  // is refused here, see test 6) still sees nothing of it
  const seen = await a.queryOne("SELECT count(*) AS n FROM t WHERE id = 1");
  eq(seen.n, 0, "no settle before execution: the statement has not run yet");

  await a.commit(); // promotes b and replays its statement
  const r = await p;
  eq(r.changes, 1, "real changes, not the placeholder 0");
  eq(r.lastInsertRowid, 1, "real lastInsertRowid (id 1 is the rowid)");
  await b.commit();

  const n = await db.queryOne("SELECT count(*) AS n FROM t");
  eq(n.n, 2, "both rows landed");
  db.close();
});

// ── 2. queued queryOne: the real row after promotion, not null ──
await asyncTest("queued queryOne settles with the real row", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const a = await db.begin();
  const b = await db.begin(); // queued

  const exec = b.execute("INSERT INTO t VALUES (7)"); // buffered
  const p = b.queryOne("SELECT id FROM t WHERE id = 7"); // buffered behind it

  let settled = false;
  p.then(() => {
    settled = true;
  });
  await tick();
  eq(settled, false, "must not settle while queued");
  // Neither buffered statement has run: the active block still sees nothing
  const pre = await a.queryOne("SELECT count(*) AS n FROM t WHERE id = 7");
  eq(pre.n, 0, "no settle before execution: the buffered INSERT has not run");

  await a.commit(); // replay: INSERT, then the SELECT
  await exec;
  const row = await p;
  eq(row.id, 7, "real row, not null");
  await b.commit();
  db.close();
});

// ── 3. an error at replay rejects the caller ──
await asyncTest("queued statement error reaches the caller", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const a = await db.begin();
  await a.execute("INSERT INTO t VALUES (1)"); // holds id 1
  const b = await db.begin(); // queued
  const p = b.execute("INSERT INTO t VALUES (1)"); // duplicate on replay

  let err = null;
  p.catch((e) => {
    err = String(e);
  });
  await a.commit(); // promotes b → the replay now hits the committed id 1

  let threw = false;
  try {
    await p;
  } catch {
    threw = true;
  }
  eq(threw, true, "replay error must reject, not vanish");
  eq(err !== null && err.includes("code=19"), true, "carries SQLITE_CONSTRAINT: " + err);
  await b.rollback();
  db.close();
});

// ── 4. queued tx.query is buffered and promoted like execute ──
await asyncTest("queued tx.query streams after promotion", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE q (id INTEGER)");
  await db.execute("INSERT INTO q VALUES (1), (2)");
  const a = await db.begin();
  const b = await db.begin(); // queued

  // A lazily started cursor only touches the worker on first iteration, so it
  // queues instead of being refused: nothing has to block to build it.
  const iter = b.query("SELECT id FROM q ORDER BY id");
  const collected = (async () => {
    const ids = [];
    for await (const row of iter) ids.push(row.id);
    return ids;
  })();
  await tick();
  await a.rollback(); // promotes b, and the buffered cursor with it
  const ids = await collected;
  eq(ids.join(","), "1,2", "queued cursor still delivered the block's rows");

  await b.rollback();
  db.close();
});

// ── 5. close settles buffered callers ──
await asyncTest("db.close() rejects statements still queued", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE c (id INTEGER)");
  const a = await db.begin();
  const b = await db.begin(); // queued
  let err = null;
  b.execute("INSERT INTO c VALUES (1)").catch((e) => {
    err = String(e);
  });
  await tick();
  eq(err, null, "still pending before close");

  db.close();
  await tick();
  eq(err !== null && err.includes("closed"), true, "settled by close: " + err);
});

// ── 6. autocommit statements are refused while a transaction owns the
// connection ──
// A bare db.execute()/query()/queryOne() used to run *inside* the open
// transaction: it looked successful, then vanished with that transaction's
// rollback (SQLite exempts no single statement from the open BEGIN). Now it
// throws — only statements tagged with a block (await db.begin()) may run or queue.
await asyncTest("autocommit statements throw while a transaction is active", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE j (id INTEGER)");
  const a = await db.begin();
  await a.execute("INSERT INTO j VALUES (1)");

  const REFUSED = "transaction is active";
  let execErr = null;
  try {
    await db.execute("INSERT INTO j VALUES (2)");
  } catch (e) {
    execErr = String(e);
  }
  eq(execErr !== null && execErr.includes(REFUSED), true, "execute: " + execErr);

  let queryOneErr = null;
  try {
    await db.queryOne("SELECT count(*) AS n FROM j");
  } catch (e) {
    queryOneErr = String(e);
  }
  eq(queryOneErr !== null && queryOneErr.includes(REFUSED), true, "queryOne: " + queryOneErr);

  let queryErr = "";
  try {
    // The cursor is lazy now: the refusal arrives on the first iteration,
    // where every `for await` is already inside `try`.
    for await (const _row of db.query("SELECT id FROM j")) {
    }
  } catch (e) {
    queryErr = String(e);
  }
  eq(queryErr.includes(REFUSED), true, "query: " + queryErr);

  // The transaction's own statements are unaffected.
  const inside = await a.queryOne("SELECT count(*) AS n FROM j");
  eq(inside.n, 1, "tx.queryOne still reads its own block");

  await a.rollback();
  // Idle again → autocommit is back on.
  await db.execute("INSERT INTO j VALUES (3)");
  const idle = await db.queryOne("SELECT count(*) AS n FROM j");
  eq(idle.n, 1, "autocommit works once no transaction is active");
  db.close();
});

// ── 7. settle ⇒ executed, at the Database level ──
// The reply for a non-queued statement is sent only after process_job ran it;
// these pin the observable half of that: once the promise settles, the effect
// is already there, and a completed cursor delivered exactly the stored rows.
await asyncTest("Database execute/queryOne/query settle after execution", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, v TEXT)");
  await db.execute("INSERT INTO s VALUES (1, 'a')");

  const r = await db.execute("INSERT INTO s VALUES (2, 'b')");
  eq(r.changes, 1, "real changes");
  const vis = await db.queryOne("SELECT v FROM s WHERE id = 2");
  eq(vis.v, "b", "execute settled ⇒ the write is already visible");

  const row = await db.queryOne("SELECT v FROM s WHERE id = ?", 2);
  eq(row.v, "b", "queryOne settled ⇒ it returned the stored row");

  const vs = [];
  for await (const x of db.query("SELECT id, v FROM s ORDER BY id")) vs.push(x.id + ":" + x.v);
  eq(vs.join(","), "1:a,2:b", "cursor delivered exactly what was written, in order");
  db.close();
});

// ── 8. active-tx execute: settled ⇒ it ran ──
await asyncTest("active-tx execute settles after it ran", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE s (id INTEGER PRIMARY KEY)");
  const tx = await db.begin();
  const r = await tx.execute("INSERT INTO s VALUES (1)");
  eq(r.changes, 1, "settle carries the real changes");

  const inside = await tx.queryOne("SELECT count(*) AS n FROM s");
  eq(inside.n, 1, "read-your-writes: the statement already ran");

  await tx.rollback();
  const after = await db.queryOne("SELECT count(*) AS n FROM s");
  eq(after.n, 0, "rollback discarded it");
  db.close();
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}
