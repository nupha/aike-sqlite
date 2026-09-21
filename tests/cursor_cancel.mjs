import { Database } from "./sqlite.aike";

const db = new Database(":memory:");
await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
for (let i = 0; i < 100; i++) await db.execute("INSERT INTO t VALUES (?)", i);

// (1) Cursor abandoned mid-iteration must not poison the result queue.
for (let round = 0; round < 3; round++) {
  const it = db.query("SELECT id FROM t ORDER BY id");
  const iter = it[Symbol.asyncIterator]();
  const first = await iter.next();
  if (!first.value || first.value.id !== 0) throw new Error("first row wrong");
  // break: drop the iterator without draining. SqlIter::drop sends CancelQuery.
  // Immediately issue another query and read it fully.
  const seen = [];
  for await (const row of db.query("SELECT id FROM t WHERE id < ? ORDER BY id", 5)) {
    seen.push(row.id);
  }
  if (seen.join(",") !== "0,1,2,3,4") throw new Error("result queue poisoned: " + seen);
}
console.log("iteration return value still intact after cancel:", await db.queryOne("SELECT COUNT(*) AS c FROM t"));

// (2) Many abandoned cursors, then normal drain still works.
for (let i = 0; i < 50; i++) {
  const iter = db.query("SELECT id FROM t ORDER BY id")[Symbol.asyncIterator]();
  await iter.next();
  iter.return(); // trigger Drop via iterator return()
}
let n = 0;
for await (const row of db.query("SELECT id FROM t")) n++;
if (n !== 100) throw new Error("expected 100 rows, got " + n);
console.log("after 50 abandoned cursors, still reads 100 rows");

console.log("ALL PASS");
