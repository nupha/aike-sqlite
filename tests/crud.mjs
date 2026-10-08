import { Database } from "./sqlite.aike";

let pass = 0;
let fail = 0;

function test(name, fn) {
  try { fn(); console.log("PASS " + name); pass++; }
  catch (e) { console.log("FAIL " + name + "  (" + e + ")"); fail++; }
}
async function asyncTest(name, fn) {
  try { await fn(); console.log("PASS " + name); pass++; }
  catch (e) { console.log("FAIL " + name + "  (" + e + ")"); fail++; }
}
function eq(a, b, msg) {
  const sa = JSON.stringify(a), sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}

// ── constructor ──
test("constructor", () => {
  const db = new Database(":memory:");
  eq(typeof db, "object");
});

// ── execute ──
await asyncTest("execute create+insert", async () => {
  const db = new Database(":memory:");
  const r1 = await db.execute("CREATE TABLE test (id INTEGER, name TEXT)");
  eq(r1.changes, 0);
  const r2 = await db.execute("INSERT INTO test VALUES (1, 'hello')");
  eq(r2.changes, 1);
  eq(r2.lastInsertRowid, 1);
});

await asyncTest("execute params", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER, name TEXT)");
  const r = await db.execute("INSERT INTO test VALUES (?, ?)", 2, "world");
  eq(r.changes, 1);
});

await asyncTest("execute sequential", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  const r = await db.execute("INSERT INTO test VALUES (1)");
  eq(r.changes, 1);
});

// ── queryOne ──
await asyncTest("queryOne row", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER, name TEXT)");
  await db.execute("INSERT INTO test VALUES (1, 'hello')");
  const row = await db.queryOne("SELECT * FROM test WHERE id = 1");
  eq(row.id, 1);
  eq(row.name, "hello");
});

await asyncTest("queryOne null", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  const row = await db.queryOne("SELECT * FROM test WHERE id = 999");
  eq(row, null);
});

// ── query (async iterator) ──
await asyncTest("query multiple rows", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER, name TEXT)");
  await db.execute("INSERT INTO test VALUES (1, 'hello')");
  await db.execute("INSERT INTO test VALUES (2, 'world')");
  const rows = [];
  for await (const row of db.query("SELECT * FROM test ORDER BY id")) rows.push(row);
  eq(rows.length, 2);
  eq(rows[0].id, 1);
  eq(rows[1].name, "world");
});

await asyncTest("query empty result", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  const rows = [];
  for await (const row of db.query("SELECT * FROM test")) rows.push(row);
  eq(rows.length, 0);
});

await asyncTest("query with params", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER, name TEXT)");
  await db.execute("INSERT INTO test VALUES (1, 'hello')");
  await db.execute("INSERT INTO test VALUES (2, 'world')");
  const rows = [];
  for await (const row of db.query("SELECT * FROM test WHERE id > ?", 0)) rows.push(row);
  eq(rows.length, 2);
});

// Regression: two db.query() cursors on one connection must interleave without
// one cancelling the other (the old single-active-cursor slot dropped the
// first cursor when the second query started).
await asyncTest("concurrent query cursors interleave", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  for (let i = 0; i < 50; i++) await db.execute("INSERT INTO test VALUES (?)", i);

  // Start a second cursor mid-iteration of the first; both must drain fully.
  let mid = false;
  const all = [];
  for await (const row of db.query("SELECT id FROM test ORDER BY id")) {
    all.push(row.id);
    if (row.id === 10 && !mid) {
      mid = true;
      for await (const r of db.query("SELECT id FROM test WHERE id >= 40 ORDER BY id")) {
        all.push(r.id + 100);
      }
    }
  }
  eq(mid, true);
  eq(all.length, 50 + 10); // 50 outer + 10 inner rows
  eq(all.slice(0, 11), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
});

// ── data types ──
await asyncTest("types", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER, val TEXT, r REAL, b BLOB)");
  const blob = new Uint8Array([1, 2, 3]);
  await db.execute("INSERT INTO t VALUES (1, NULL, 3.14, ?)", blob);
  const row = await db.queryOne("SELECT * FROM t WHERE id = 1");
  eq(row.val, null);
  eq(row.r, 3.14);
  eq(row.b instanceof Uint8Array, true);
  eq(row.b.length, 3);
});

// ── error handling ──
await asyncTest("error on invalid sql", async () => {
  const db = new Database(":memory:");
  let threw = false;
  try { await db.execute("INVALID SQL"); } catch (e) { threw = true; }
  eq(threw, true);
});

await asyncTest("constraint error message carries code", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  let msg = "";
  try { await db.execute("INSERT INTO t VALUES (1)"); } catch (e) { msg = String(e); }
  // SQLITE_CONSTRAINT is 19. (This asserted 16, the `ffi::ErrorCode` enum
  // discriminant, while sqlite_err_msg wrote `code as i32`.)
  eq(msg.includes("code=19"), true);
});

// ── close ──
test("close", () => {
  const db = new Database(":memory:");
  db.close();
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else { console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)"); process.exit(1); }
