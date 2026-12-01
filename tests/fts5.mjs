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

function assert(condition, msg) {
  if (!condition) throw Error(msg || "assertion failed");
}

// ── 1. 基本 MATCH 查询 ──
await asyncTest("basic MATCH query", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");
  await db.execute("INSERT INTO docs VALUES ('foo bar baz')");

  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "hello"
  ))
    rows.push(row);
  eq(rows.length, 2);
  db.close();
});

// ── 2. BM25 排序 ──
await asyncTest("BM25 ranking", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute(
    "INSERT INTO docs VALUES ('the quick brown fox jumps over the lazy dog')"
  );
  await db.execute("INSERT INTO docs VALUES ('the fox')");
  await db.execute(
    "INSERT INTO docs VALUES ('quick brown fox quick brown fox quick brown fox')"
  );

  const rows = [];
  for await (const row of db.query(
    "SELECT *, bm25(docs) as rank FROM docs WHERE docs MATCH ? ORDER BY rank",
    "fox"
  ))
    rows.push(row);

  // BM25 返回负值，越小（越负）表示相关性越高
  assert(rows.length === 3, "should return 3 rows");
  assert(
    rows[0].rank < rows[1].rank,
    "first row should have lower (better) rank"
  );
  db.close();
});

// ── 3. 列权重 ──
await asyncTest("column weights", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE docs USING fts5(title, body)"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('sqlite guide', 'learn sqlite database')"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('database guide', 'sqlite is a database')"
  );

  // 权重：title=2, body=1，title 匹配的应该排在前面
  const rows = [];
  for await (const row of db.query(
    "SELECT *, bm25(docs, 2.0, 1.0) as rank FROM docs WHERE docs MATCH ? ORDER BY rank",
    "sqlite"
  ))
    rows.push(row);

  eq(rows.length, 2);
  // 第一行应该是 title 匹配的
  assert(
    rows[0].title === "sqlite guide",
    "title match should rank higher"
  );
  db.close();
});

// ── 4. 短语查询 ──
await asyncTest("phrase query", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute(
    "INSERT INTO docs VALUES ('the quick brown fox')"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('quick brown the fox')"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('brown quick fox')"
  );

  // 短语查询要求精确顺序
  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    '"quick brown"'
  ))
    rows.push(row);

  eq(rows.length, 2); // 只有前两行匹配
  db.close();
});

// ── 5. 布尔查询 ──
await asyncTest("boolean query", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");
  await db.execute("INSERT INTO docs VALUES ('world sqlite')");

  // AND 查询
  const andRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "hello AND sqlite"
  ))
    andRows.push(row);
  eq(andRows.length, 1);
  eq(andRows[0].content, "hello sqlite");

  // OR 查询
  const orRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "hello OR world"
  ))
    orRows.push(row);
  eq(orRows.length, 3);

  // NOT 查询
  const notRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "hello NOT sqlite"
  ))
    notRows.push(row);
  eq(notRows.length, 1);
  eq(notRows[0].content, "hello world");
  db.close();
});

// ── 6. 高亮功能 ──
await asyncTest("highlight", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute(
    "INSERT INTO docs VALUES ('the quick brown fox jumps over the lazy dog')"
  );

  const rows = [];
  for await (const row of db.query(
    "SELECT highlight(docs, 0, '<b>', '</b>') as highlighted FROM docs WHERE docs MATCH ?",
    "quick fox"
  ))
    rows.push(row);

  eq(rows.length, 1);
  assert(
    rows[0].highlighted.includes("<b>quick</b>"),
    "should highlight quick"
  );
  assert(
    rows[0].highlighted.includes("<b>fox</b>"),
    "should highlight fox"
  );
  db.close();
});

// ── 7. 片段提取 ──
await asyncTest("snippet", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute(
    "INSERT INTO docs VALUES ('the quick brown fox jumps over the lazy dog. the fox was very clever and fast.')"
  );

  const rows = [];
  for await (const row of db.query(
    "SELECT snippet(docs, 0, '<b>', '</b>', '...', 10) as snip FROM docs WHERE docs MATCH ?",
    "fox"
  ))
    rows.push(row);

  eq(rows.length, 1);
  assert(rows[0].snip.length > 0, "snippet should not be empty");
  assert(
    rows[0].snip.includes("<b>fox</b>"),
    "snippet should highlight match"
  );
  db.close();
});

// ── 8. 多列索引 ──
await asyncTest("multi-column index", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE docs USING fts5(title, body, tags)"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('sqlite guide', 'learn sqlite', 'database,sql')"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('python guide', 'learn python', 'programming')"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('sql tutorial', 'database basics', 'sql,database')"
  );

  // 搜索特定列
  const titleRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH 'title:sqlite'"
  ))
    titleRows.push(row);
  eq(titleRows.length, 1);
  eq(titleRows[0].title, "sqlite guide");

  // 搜索所有列
  const allRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH 'database'"
  ))
    allRows.push(row);
  eq(allRows.length, 2);
  db.close();
});

// ── 9. 通配符查询 ──
await asyncTest("wildcard query", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello')");
  await db.execute("INSERT INTO docs VALUES ('help')");
  await db.execute("INSERT INTO docs VALUES ('hero')");

  // 前缀查询
  const prefixRows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "he*"
  ))
    prefixRows.push(row);
  eq(prefixRows.length, 3);
  db.close();
});

// ── 10. 列过滤 ──
await asyncTest("column filter in results", async () => {
  const db = new Database(":memory:");
  await db.execute(
    "CREATE VIRTUAL TABLE docs USING fts5(title, body)"
  );
  await db.execute(
    "INSERT INTO docs VALUES ('sqlite guide', 'learn sqlite database')"
  );

  const rows = [];
  for await (const row of db.query(
    "SELECT title FROM docs WHERE docs MATCH 'sqlite'"
  ))
    rows.push(row);

  eq(rows.length, 1);
  eq(rows[0].title, "sqlite guide");
  assert(!("body" in rows[0]), "should not include body column");
  db.close();
});

// ── 11. 事务中的 FTS5 ──
await asyncTest("FTS5 in transaction", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");

  const tx = await db.begin();
  await tx.execute("INSERT INTO docs VALUES ('hello world')");
  await tx.execute("INSERT INTO docs VALUES ('hello sqlite')");
  await tx.commit();

  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "hello"
  ))
    rows.push(row);
  eq(rows.length, 2);
  db.close();
});

// ── 12. 删除操作 ──
await asyncTest("delete from FTS5", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");

  // 删除一行
  await db.execute(
    "DELETE FROM docs WHERE rowid = (SELECT rowid FROM docs WHERE content = 'hello world')"
  );

  const rows = [];
  for await (const row of db.query("SELECT * FROM docs")) rows.push(row);
  eq(rows.length, 1);
  eq(rows[0].content, "hello sqlite");
  db.close();
});

// ── 13. 更新操作 ──
await asyncTest("update FTS5 content", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");

  // FTS5 不支持直接 UPDATE，需要删除后重新插入
  await db.execute("DELETE FROM docs WHERE rowid = 1");
  await db.execute("INSERT INTO docs(rowid, content) VALUES (1, 'hello sqlite')");

  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "sqlite"
  ))
    rows.push(row);
  eq(rows.length, 1);
  eq(rows[0].content, "hello sqlite");
  db.close();
});

// ── 14. 大量数据测试 ──
await asyncTest("bulk insert and search", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");

  // 插入 100 行
  for (let i = 0; i < 100; i++) {
    await db.execute("INSERT INTO docs VALUES (?)", `document number ${i}`);
  }

  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ? ORDER BY rowid",
    "document"
  ))
    rows.push(row);
  eq(rows.length, 100);
  db.close();
});

// ── 15. 空结果测试 ──
await asyncTest("empty result set", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");

  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "nonexistent"
  ))
    rows.push(row);
  eq(rows.length, 0);
  db.close();
});

// ── 16. 特殊字符处理 ──
await asyncTest("special characters", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('c plus plus programming')");
  await db.execute("INSERT INTO docs VALUES ('node.js tutorial')");

  // 搜索包含特殊字符的内容
  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ?",
    "plus"
  ))
    rows.push(row);
  eq(rows.length, 1);
  db.close();
});

// ── 17. 事务回滚后 FTS5 状态 ──
await asyncTest("FTS5 after transaction rollback", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");

  const tx = await db.begin();
  await tx.execute("INSERT INTO docs VALUES ('hello world')");
  await tx.rollback();

  const rows = [];
  for await (const row of db.query("SELECT * FROM docs")) rows.push(row);
  eq(rows.length, 0);
  db.close();
});

// ── 18. 多表联合查询 ──
await asyncTest("FTS5 with regular table join", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("CREATE TABLE metadata (doc_id INTEGER, category TEXT)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");
  await db.execute("INSERT INTO metadata VALUES (1, 'greeting')");
  await db.execute("INSERT INTO metadata VALUES (2, 'database')");

  const rows = [];
  for await (const row of db.query(
    "SELECT d.content, m.category FROM docs d JOIN metadata m ON d.rowid = m.doc_id WHERE d.docs MATCH ?",
    "hello"
  ))
    rows.push(row);
  eq(rows.length, 2);
  db.close();
});

// ── 19. LIKE 与 FTS5 混合使用 ──
await asyncTest("LIKE with FTS5", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");

  // 先用 FTS5 过滤，再用 LIKE 精确匹配
  const rows = [];
  for await (const row of db.query(
    "SELECT * FROM docs WHERE docs MATCH ? AND content LIKE ?",
    "hello",
    "%sqlite%"
  ))
    rows.push(row);
  eq(rows.length, 1);
  eq(rows[0].content, "hello sqlite");
  db.close();
});

// ── 20. 聚合函数 ──
await asyncTest("aggregate functions with FTS5", async () => {
  const db = new Database(":memory:");
  await db.execute("CREATE VIRTUAL TABLE docs USING fts5(content)");
  await db.execute("INSERT INTO docs VALUES ('hello world')");
  await db.execute("INSERT INTO docs VALUES ('hello sqlite')");
  await db.execute("INSERT INTO docs VALUES ('foo bar')");

  const row = await db.queryOne(
    "SELECT COUNT(*) as cnt FROM docs WHERE docs MATCH ?",
    "hello"
  );
  eq(row.cnt, 2);
  db.close();
});

// ── 总结 ──
if (fail === 0) console.log("ALL PASS (" + pass + " tests)");
else {
  console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)");
  process.exit(1);
}
