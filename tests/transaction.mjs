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
function eq(a, b, msg) {
  const sa = JSON.stringify(a),
    sb = JSON.stringify(b);
  if (sa !== sb)
    throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}

// ── Basic transaction operations ──

await asyncTest("transaction commit", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  const tx = await db.begin();
  await tx.execute("INSERT INTO test VALUES (1)");
  await tx.execute("INSERT INTO test VALUES (2)");
  await tx.commit();
  const rows = [];
  for await (const row of db.query("SELECT * FROM test ORDER BY id"))
    rows.push(row);
  eq(rows.length, 2);
});

await asyncTest("transaction rollback", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  const tx = await db.begin();
  await tx.execute("INSERT INTO test VALUES (1)");
  await tx.rollback();
  const rows = [];
  for await (const row of db.query("SELECT * FROM test")) rows.push(row);
  eq(rows.length, 0);
});

await asyncTest("transaction queryOne", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  await db.execute("INSERT INTO test VALUES (1)");
  const tx = await db.begin();
  const row = await tx.queryOne("SELECT * FROM test WHERE id = 1");
  eq(row.id, 1);
  await tx.commit();
});

await asyncTest("transaction query", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE test (id INTEGER)");
  await db.execute("INSERT INTO test VALUES (1)");
  await db.execute("INSERT INTO test VALUES (2)");
  const tx = await db.begin();
  const rows = [];
  for await (const row of tx.query("SELECT * FROM test ORDER BY id"))
    rows.push(row);
  eq(rows.length, 2);
  await tx.commit();
});

// ── Transaction ordering and visibility ──

await asyncTest("sequential tx commit order", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE log (tx_id INTEGER, seq INTEGER)");

  for (let i = 1; i <= 3; i++) {
    const tx = await db.begin();
    await tx.execute("INSERT INTO log VALUES (?, ?)", i, i * 10);
    await tx.execute("INSERT INTO log VALUES (?, ?)", i, i * 10 + 1);
    await tx.commit();
  }

  const rows = [];
  for await (const row of db.query("SELECT * FROM log ORDER BY rowid"))
    rows.push(row);
  eq(rows.length, 6);
  eq(rows[0].tx_id, 1);
  eq(rows[1].tx_id, 1);
  eq(rows[2].tx_id, 2);
  eq(rows[3].tx_id, 2);
  eq(rows[4].tx_id, 3);
  eq(rows[5].tx_id, 3);
});

await asyncTest("tx commit then query visible to next tx", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER, val TEXT)");

  const tx1 = await db.begin();
  await tx1.execute("INSERT INTO t VALUES (1, 'first')");
  await tx1.commit();

  const check = await db.queryOne("SELECT val FROM t WHERE id = 1");
  eq(check.val, "first");

  const tx2 = await db.begin();
  const row = await tx2.queryOne("SELECT val FROM t WHERE id = 1");
  eq(row.val, "first");
  await tx2.execute("INSERT INTO t VALUES (2, 'second')");
  await tx2.commit();

  const tx3 = await db.begin();
  const row1 = await tx3.queryOne("SELECT * FROM t WHERE id = 1");
  const row2 = await tx3.queryOne("SELECT * FROM t WHERE id = 2");
  eq(row1.id, 1);
  eq(row2.id, 2);
  await tx3.commit();
});

await asyncTest("rollback then new tx", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER)");

  const tx1 = await db.begin();
  await tx1.execute("INSERT INTO t VALUES (1)");
  await tx1.rollback();

  const tx2 = await db.begin();
  await tx2.execute("INSERT INTO t VALUES (2)");
  await tx2.commit();

  const rows = [];
  for await (const row of db.query("SELECT * FROM t ORDER BY id"))
    rows.push(row);
  eq(rows.length, 1);
  eq(rows[0].id, 2);
});

await asyncTest("read-your-writes in tx", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE TABLE t (id INTEGER, val TEXT)");

  const tx = await db.begin();
  await tx.execute("INSERT INTO t VALUES (1, 'before')");
  await tx.execute("UPDATE t SET val = 'after' WHERE id = 1");
  const row = await tx.queryOne("SELECT val FROM t WHERE id = 1");
  eq(row.val, "after");
  await tx.commit();
});

await asyncTest("tx is closed after commit/rollback", async () => {
  for (const end of ["commit", "rollback"]) {
    const db = new Database(":memory:");
    await db.execute("CREATE TABLE t (id INTEGER)");

    const tx = await db.begin();
    await tx.execute("INSERT INTO t VALUES (1)");
    await tx[end]();

    const fns = [
      () => tx.execute("INSERT INTO t VALUES (2)"),
      () => tx.queryOne("SELECT * FROM t"),
      () => tx.query("SELECT * FROM t"),
      () => tx.commit(),
      () => tx.rollback(),
    ];
    for (const fn of fns) {
      try {
        await fn();
        throw Error("expected throw");
      } catch (e) {
        if (String(e).indexOf("transaction is closed") < 0) throw e;
      }
    }
  }
});

await asyncTest("un-awaited commit/rollback still closes tx", async () => {
  for (const end of ["commit", "rollback"]) {
    const db = new Database(":memory:");
    await db.execute("CREATE TABLE t (id INTEGER)");

    const tx = await db.begin();
    await tx.execute("INSERT INTO t VALUES (1)");
    tx[end]();
    try {
      await tx.execute("INSERT INTO t VALUES (2)");
      throw Error("expected throw");
    } catch (e) {
      if (String(e).indexOf("transaction is closed") < 0) throw e;
    }
    await db.execute("CREATE TABLE dummy (x INTEGER)");
    const row = await db.queryOne("SELECT count(*) AS n FROM t");
    eq(row.n, end === "commit" ? 1 : 0);
  }
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}
