import { Database } from "./sqlite.aike";

let pass = 0;
let fail = 0;

async function asyncTest(name, fn) {
  try { await fn(); console.log("PASS " + name); pass++; }
  catch (e) { console.log("FAIL " + name + "  (" + e + ")"); fail++; }
}
function eq(a, b, msg) {
  const sa = JSON.stringify(a), sb = JSON.stringify(b);
  if (sa !== sb) throw Error((msg ? msg + ": " : "") + "got " + sa + ", expected " + sb);
}

// ── Scenario: ravenclaw server (docs/storage_plan.md) ──
//
// One workspace Database is shared across concurrent async tasks. The store
// layer runs lazy db.query() cursors (listSessions / loadMessages / syncMirror)
// while other tasks start more queries on the same connection. The old
// single-active-cursor slot dropped the first cursor whenever a second
// db.query() started, surfacing as:
//   query 39 was cancelled (new query 40 started)  at listSessions
// This test forces that exact interleaving: N tasks hold N open cursors at the
// same time (a rendezvous barrier guarantees overlap), then drain them all.
async function scenarioConcurrentCursors() {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE TABLE sessions (id TEXT PRIMARY KEY, root_agent TEXT, updated_at INTEGER)",
  );
  for (let i = 0; i < 200; i++) {
    await db.execute(
      "INSERT INTO sessions VALUES (?, ?, ?)",
      "sess-" + i,
      "agent-" + (i % 10),
      i,
    );
  }

  const N = 8; // concurrent cursor holders
  const RENDEZVOUS = 5; // rows read before the barrier
  const reached = new Array(N).fill(false);
  let barrierResolve;
  const barrier = new Promise((r) => { barrierResolve = r; });

  // listSessions: SELECT * FROM sessions ORDER BY updated_at DESC
  const listTasks = [];
  for (let t = 0; t < N; t++) {
    listTasks.push((async () => {
      const rows = [];
      for await (const row of db.query("SELECT * FROM sessions ORDER BY updated_at DESC")) {
        rows.push(String(row.id));
        if (rows.length === RENDEZVOUS && !reached[t]) {
          reached[t] = true;
          if (reached.every(Boolean)) barrierResolve();
          await barrier; // hold the cursor open until every task is here
        }
      }
      return rows;
    })());
  }

  // Meanwhile a concurrent writer keeps doing loadMessages-style reads and
  // writes on the same connection — the pressure that triggered the cancel.
  const writerTasks = [];
  for (let w = 0; w < 4; w++) {
    writerTasks.push((async () => {
      const all = [];
      for (let i = 0; i < 10; i++) {
        // loadMessages: SELECT * FROM messages ... ORDER BY seq
        for await (const r of db.query(
          "SELECT id FROM sessions WHERE updated_at >= 0 ORDER BY id LIMIT 20",
        )) all.push(String(r.id));
        // upsertSession-style write
        await db.execute(
          "UPDATE sessions SET updated_at = updated_at + 1 WHERE id = ?",
          "sess-" + (i % 200),
        );
        await db.execute("INSERT INTO sessions (id, root_agent, updated_at) VALUES (?, ?, ?) " +
          "ON CONFLICT(id) DO UPDATE SET updated_at = excluded.updated_at",
          "tmp-" + w + "-" + i, "agent", 0);
      }
      return all;
    })());
  }

  const [lists, writerRows] = await Promise.all([Promise.all(listTasks), Promise.all(writerTasks)]);

  // Every listSessions cursor drained all 200 rows, none cancelled mid-iteration.
  for (const rows of lists) eq(rows.length, 200, "listSessions cursor truncated");
  eq(lists[0][0], "sess-199"); // ORDER BY updated_at DESC puts the newest first
  eq(writerRows.length, 4);
}

await asyncTest("concurrent listSessions cursors never cancel each other", scenarioConcurrentCursors);

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else { console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)"); process.exit(1); }
