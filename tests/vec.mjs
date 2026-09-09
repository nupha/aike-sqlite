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

// ── sqlite-vec basic functionality ──
await asyncTest("sqlite-vec version check", async () => {
  const db = new Database(":memory:");
  const row = await db.queryOne("SELECT vec_version() AS version");
  eq(row !== null, true);
  eq(typeof row.version === "string", true);
  console.log("  vec_version: " + row.version);
  db.close();
});

await asyncTest("create vec0 virtual table", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[3])",
  );
  // Verify table was created
  const row = await db.queryOne(
    "SELECT name FROM sqlite_master WHERE type='table' AND name='vec_items'",
  );
  eq(row !== null, true);
  db.close();
});

await asyncTest("insert and query vectors", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[3])",
  );

  // Insert vectors using vec_f32 function
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (1, vec_f32(?))",
    new Float32Array([1.0, 0.0, 0.0]),
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (2, vec_f32(?))",
    new Float32Array([0.0, 1.0, 0.0]),
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (3, vec_f32(?))",
    new Float32Array([0.0, 0.0, 1.0]),
  );

  // Verify insertion
  const countRow = await db.queryOne("SELECT COUNT(*) AS cnt FROM vec_items");
  eq(countRow.cnt, 3);

  db.close();
});

await asyncTest("KNN vector search", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[3])",
  );

  // Insert vectors
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (1, vec_f32(?))",
    new Float32Array([1.0, 0.0, 0.0]),
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (2, vec_f32(?))",
    new Float32Array([0.0, 1.0, 0.0]),
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (3, vec_f32(?))",
    new Float32Array([0.0, 0.0, 1.0]),
  );

  // Query for nearest neighbors to [1, 0, 0]
  const queryVec = new Float32Array([1.0, 0.0, 0.0]);
  const rows = [];
  for await (const row of db.query(
    "SELECT id, distance FROM vec_items WHERE embedding MATCH ? ORDER BY distance LIMIT 2",
    queryVec,
  )) {
    rows.push(row);
  }

  // Should return 2 results
  eq(rows.length, 2);
  // First result should be id=1 (exact match, distance=0)
  eq(rows[0].id, 1);
  eq(rows[0].distance, 0);
  // Second result should be id=2 or id=3 (both equidistant)
  eq(rows[1].id === 2 || rows[1].id === 3, true);

  db.close();
});

await asyncTest("vector search with JSON input", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[3])",
  );

  // Insert vectors using JSON format
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (1, ?)",
    "[1.0, 0.0, 0.0]",
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding) VALUES (2, ?)",
    "[0.0, 1.0, 0.0]",
  );

  // Query using JSON format
  const rows = [];
  for await (const row of db.query(
    "SELECT id, distance FROM vec_items WHERE embedding MATCH ? ORDER BY distance LIMIT 1",
    "[1.0, 0.0, 0.0]",
  )) {
    rows.push(row);
  }

  eq(rows.length, 1);
  eq(rows[0].id, 1);
  eq(rows[0].distance, 0);

  db.close();
});

await asyncTest("vector search with metadata columns", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[3], metadata TEXT)",
  );

  // Insert vectors with metadata
  await db.execute(
    "INSERT INTO vec_items (id, embedding, metadata) VALUES (1, vec_f32(?), ?)",
    new Float32Array([1.0, 0.0, 0.0]),
    "item A",
  );
  await db.execute(
    "INSERT INTO vec_items (id, embedding, metadata) VALUES (2, vec_f32(?), ?)",
    new Float32Array([0.0, 1.0, 0.0]),
    "item B",
  );

  // Query with metadata
  const rows = [];
  for await (const row of db.query(
    "SELECT id, metadata, distance FROM vec_items WHERE embedding MATCH ? ORDER BY distance LIMIT 2",
    new Float32Array([1.0, 0.0, 0.0]),
  )) {
    rows.push(row);
  }

  eq(rows.length, 2);
  eq(rows[0].id, 1);
  eq(rows[0].metadata, "item A");
  eq(rows[0].distance, 0);

  db.close();
});

await asyncTest("vector search in memory database", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE vec_items USING vec0(id INTEGER PRIMARY KEY, embedding float[4])",
  );

  // Insert multiple vectors
  for (let i = 0; i < 10; i++) {
    const vec = new Float32Array([i, i * 0.1, i * 0.01, i * 0.001]);
    await db.execute(
      "INSERT INTO vec_items (id, embedding) VALUES (?, vec_f32(?))",
      i + 1,
      vec,
    );
  }

  // Query for nearest neighbors
  const queryVec = new Float32Array([5.0, 0.5, 0.05, 0.005]);
  const rows = [];
  for await (const row of db.query(
    "SELECT id, distance FROM vec_items WHERE embedding MATCH ? ORDER BY distance LIMIT 3",
    queryVec,
  )) {
    rows.push(row);
  }

  eq(rows.length, 3);
  // First result should be id=6 (closest to query)
  eq(rows[0].id, 6);

  db.close();
});

if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}
