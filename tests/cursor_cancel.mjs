// Cursor cancellation.
//
// A lazy cursor owns a live SQLite statement, so abandoning it must release
// that statement, not leave it until db.close(). The observable used here is a
// same-connection DROP TABLE: SQLite answers "database table is locked" while a
// statement is still reading the table, and succeeds once the cursor is gone.
//
// Note the batch size (64 rows): a table that fits in one batch is exhausted by
// the first next(), so this needs more rows than that to keep a cursor live.
import { Database } from "./sqlite.aike";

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
function eq(actual, expected, msg) {
  const sa = JSON.stringify(actual), sb = JSON.stringify(expected);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}

const ROWS = 200;

// true: the table is free and was dropped. false: a live cursor still holds it.
async function dropIfUnlocked(db, table) {
  try {
    await db.execute("DROP TABLE " + table);
    return true;
  } catch (e) {
    if (String(e).includes("database table is locked")) return false;
    throw e;
  }
}

const db = new Database(":memory:");
await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
for (let i = 0; i < ROWS; i++) await db.execute("INSERT INTO t VALUES (?)", i);

// (1) A cursor left mid-iteration must not disturb another query on the same
// connection, and must stay intact — a second query must not cancel it.
await asyncTest("unfinished cursor survives an interleaved query", async () => {
  for (let round = 0; round < 3; round++) {
    const iter = db.query("SELECT id FROM t ORDER BY id")[Symbol.asyncIterator]();
    const first = await iter.next();
    eq(first.value && first.value.id, 0, "first row wrong");

    const seen = [];
    for await (const row of db.query("SELECT id FROM t WHERE id < ? ORDER BY id", 5)) {
      seen.push(row.id);
    }
    eq(seen, [0, 1, 2, 3, 4], "interleaved query wrong");

    // The interleaved query must not have cancelled the first cursor: drain it.
    let n = 1;
    for (;;) {
      const next = await iter.next();
      if (next.done) break;
      n++;
    }
    eq(n, ROWS, "cursor truncated after interleaved query");

    await iter.return(); // already exhausted; keeps the test from leaving it to GC
  }
});

// (2) return() must release the underlying statement.
await asyncTest("return() releases the cursor", async () => {
  await db.execute("CREATE TABLE u (id INTEGER PRIMARY KEY)");
  for (let i = 0; i < ROWS; i++) await db.execute("INSERT INTO u VALUES (?)", i);

  const iter = db.query("SELECT id FROM u ORDER BY id")[Symbol.asyncIterator]();
  await iter.next();
  eq(await dropIfUnlocked(db, "u"), false, "live cursor did not hold the table");

  await iter.return();
  const after = await iter.next();
  eq(after.done, true, "next() after return() must be done");
  eq(await dropIfUnlocked(db, "u"), true, "return() did not release the cursor");
});

// (3) Fifty abandoned cursors must all be released: one leaked cursor is enough
// to keep the table locked and fail the DROP.
await asyncTest("50 returned cursors leave no statements behind", async () => {
  await db.execute("CREATE TABLE s (id INTEGER PRIMARY KEY)");
  for (let i = 0; i < ROWS; i++) await db.execute("INSERT INTO s VALUES (?)", i);

  for (let i = 0; i < 50; i++) {
    const iter = db.query("SELECT id FROM s ORDER BY id")[Symbol.asyncIterator]();
    await iter.next();
    await iter.return();
  }
  eq(await dropIfUnlocked(db, "s"), true, "a cancelled cursor was still holding the table");

  let n = 0;
  for await (const row of db.query("SELECT id FROM t")) n++;
  eq(n, ROWS, "full scan after cancels");
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}
