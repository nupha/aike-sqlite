// Database.deserialize() takes ownership of the buffer it is handed: SQLite
// frees it on close (SQLITE_DESERIALIZE_FREEONCLOSE) and, because the
// deserialize is resizable, may realloc it. So the buffer must come from
// sqlite3_malloc64 — a Rust allocation must never be passed, or it gets freed
// once by SQLite and once by Rust, which aborts the process with
// STATUS_HEAP_CORRUPTION as soon as the heap is walked again.
//
// The corruption is not a catchable JS error: it kills the whole process, which
// is exactly what this file detects. If the bug returns, this run never prints
// "ALL PASS" and the runner sees a non-zero exit.
//
// Heap corruption is probabilistic, so this deliberately maximises the odds:
// a multi-page buffer, writes that force SQLite to grow (realloc) it, many
// deserialize/close cycles, and allocation churn that touches every page after
// each close.
import { Database } from "./sqlite.aike";

let pass = 0;
let fail = 0;

function test(name, fn) {
  try {
    fn();
    console.log("PASS " + name);
    pass++;
  } catch (e) {
    console.log("FAIL " + name + "  (" + e + ")");
    fail++;
  }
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
function eq(a, b, msg) {
  const sa = JSON.stringify(a), sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}

// Touch every page of a large allocation, so freed-block metadata gets walked
// while the heap is still damaged.
function churn() {
  const blocks = [];
  for (let i = 0; i < 400; i++) {
    const b = new Array(512 + i * 7).fill(i);
    blocks.push(b);
  }
  let sum = 0;
  for (const b of blocks) sum += b.length;
  return sum;
}

const ROWS = 4000;

async function buildSource() {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
  await db.execute("BEGIN");
  for (let i = 0; i < ROWS; i++) {
    await db.execute("INSERT INTO t VALUES (?, ?)", i, "row-" + i + "-".repeat(i % 40));
  }
  await db.execute("COMMIT");
  const bytes = await db.serialize();
  db.close();
  return bytes;
}

await asyncTest("round trip restores rows", async () => {
  const bytes = await buildSource();
  // Multi-page, so the buffer is big enough that a bad free is not a no-op.
  if (bytes.length < 64 * 1024) throw Error("buffer too small to be meaningful: " + bytes.length);

  const db2 = Database.deserialize(bytes);
  const count = await db2.queryOne("SELECT COUNT(*) AS c FROM t");
  eq(count.c, ROWS, "row count");
  let n = 0;
  for await (const row of db2.query("SELECT id FROM t ORDER BY id")) n++;
  eq(n, ROWS, "iterated rows");
  db2.close();
  churn();
});

await asyncTest("deserialized db accepts writes", async () => {
  const bytes = await buildSource();
  const db2 = Database.deserialize(bytes);
  await db2.execute("INSERT INTO t VALUES (?, ?)", 99999, "grown");
  // Writing grows the image: SQLite may realloc the buffer it owns, which is
  // the second way a foreign-owned buffer breaks.
  for (let i = 0; i < 400; i++) {
    await db2.execute("INSERT INTO t VALUES (?, ?)", 100000 + i, "x".repeat(200));
  }
  const count = await db2.queryOne("SELECT COUNT(*) AS c FROM t");
  eq(count.c, ROWS + 401, "row count after writes");
  db2.close();
  churn();
});

await asyncTest("many deserialize/close cycles", async () => {
  const bytes = await buildSource();
  for (let round = 0; round < 25; round++) {
    const db2 = Database.deserialize(bytes);
    const count = await db2.queryOne("SELECT COUNT(*) AS c FROM t");
    eq(count.c, ROWS, "round " + round);
    db2.close();
    churn();
  }
});

await asyncTest("source db is unaffected by deserialize", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  const bytes = await db.serialize();

  const a = Database.deserialize(bytes);
  const b = Database.deserialize(bytes);
  eq((await a.queryOne("SELECT COUNT(*) AS c FROM t")).c, 1, "first copy");
  eq((await b.queryOne("SELECT COUNT(*) AS c FROM t")).c, 1, "second copy");
  // Writing one copy must not disturb the other: with a shared, wrongly-owned
  // buffer these two can alias the same memory.
  await a.execute("INSERT INTO t VALUES (2)");
  eq((await a.queryOne("SELECT COUNT(*) AS c FROM t")).c, 2, "written copy grew");
  eq((await b.queryOne("SELECT COUNT(*) AS c FROM t")).c, 1, "other copy untouched");
  a.close();
  b.close();
  db.close();
  churn();
});

test("process survived every close", () => {
  eq(pass > 0, true, "at least the async tests ran");
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}