# aike-sqlite

SQLite native extension (a Zapi module) for the [aike](https://github.com/nupha/zuqe) runtime. It wraps `rusqlite` (bundled SQLite) in two thin classes — `Database` and `Transaction` — for JS/TS scripts: no ORM, no query builder, no `Statement` handle; you write plain SQL.

- **Fully async, nothing blocks the loop**: every method returns a Promise (`db.query()` returns a lazy async iterator). There is no synchronous variant — not even a handle-returning `begin()`: a wait on the JS thread would freeze the event loop for as long as the worker is busy, and can deadlock outright when the answer needs JS to run (aike-postgres #288).
- **One worker thread per connection**: all blocking SQLite I/O runs on that thread, so the JS event loop is never stalled. The JS side only holds handles and never touches SQLite state directly.
- **FTS5 + sqlite-vec built in**: full-text search (BM25) and vector search (`vec0` virtual tables) work out of the box. sqlite-vec is registered on every connection at load time via `sqlite3_auto_extension`, so searching is plain SQL — no extra JS API.
- **WAL by default**: a file database opens with `journal_mode=WAL` and `busy_timeout=5000` (`:memory:` skips WAL). Both can be overridden with a `PRAGMA`.

## Two kinds of transactions: declared vs autocommit

There are exactly two execution paths.

|                                   | **Autocommit**                                                                | **Declared transaction (a block)**                                                                      |
| --------------------------------- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| How it comes about                | Calling `db.execute` / `db.query` / `db.queryOne` directly, without `begin()` | An explicit block from `const tx = await db.begin(kind?)`                                                     |
| Scope                             | One statement, wrapped in SQLite's implicit `BEGIN…COMMIT`; atomic on its own | A group of statements that live or die together via `tx.commit()` / `tx.rollback()`                     |
| Who sees it                       | Effective once the statement finishes; visible to every later read            | Only through `tx.*` (a bare read on the same connection is refused by rule 1, so there is no ambiguity) |
| Relation to a running transaction | **Mutually exclusive**: refused whenever some `begin()` holds the connection  | **Two lanes**: the active block runs immediately; a new block queues and is promoted in order           |
| When to use                       | Single reads/writes, DDL, PRAGMA — while the connection is idle               | Any write that must succeed or fail as a whole                                                          |

**Rules (hard — violations throw)**

1. **Autocommit only when the connection is idle.** While a transaction is active, any bare `db.execute/query/queryOne` throws `TypeError: a transaction is active: autocommit statements are not allowed; …`. Left alone it would join that transaction and vanish with its rollback — SQLite exempts no single statement from an open `BEGIN`, so it is refused instead. Use `tx.*`.
2. **Only a `begin()` transaction can queue.** `await db.begin()` resolves immediately when another transaction is running; the block then waits in a FIFO and is promoted, in order, after the previous one commits or rolls back.
3. **Nothing settles before it has really run.** No operation ever hands back a result the database has not produced: every Promise and every cursor row is delivered after the statement actually executed. What differs is only _when it gets its turn_:

**`Database` (autocommit).** Allowed only while the connection is idle. Whenever a transaction holds it, `db.execute`, `db.queryOne` and `db.query` all fail with `TypeError: a transaction is active: autocommit statements are not allowed; …`. When idle they are plain: `execute` and `queryOne` resolve after the statement ran, and `query` returns a lazy cursor that starts on the first iteration and delivers each 64-row batch only after fetching it.

**`Transaction`, active block.** Your statements run right away, and they stay inside the block: nothing outside it can touch them (rule 1), and they die with the block's `rollback`.

- `execute` / `queryOne` resolve with the real `changes` / row once the statement ran.
- `query` returns a lazy cursor that reads the block's own data once iterated.
- `commit()` / `rollback()` end the block.

**`Transaction`, queued block.** The block waits in line, so its statements wait too:

- `execute` / `queryOne` resolve only after the block is promoted and the statement actually replayed — the real result, or the real error.
- `query` queues like any other statement, because a cursor is only a handle until it is iterated: the `QueryStart` job joins the block's buffer and runs on promotion.
- `commit()` / `rollback()` throw `transaction not active` and close the handle (a later call throws `transaction is closed`); wait until the block is active.
- `savepoint()` queues with the block like every other statement of it, so it belongs to **this** block and replays on promotion.

`await db.begin()` resolves as soon as the worker answers — on a busy connection the block simply joins the queue (the await covers the FIFO wait, and the event loop keeps running while it does). `db.close()` is unaffected by any of the above: statements still queued are rejected with `database is closed`, so no Promise is left pending forever.

Minimal demo (runs on its own):

```js
#!/usr/bin/env aike -m
import { Database } from "sqlite";

const db = new Database(":memory:");
await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");

// idle: autocommit works
await db.execute("INSERT INTO t VALUES (1)");

// a transaction is active: autocommit is refused
const tx = await db.begin();
try {
  await db.execute("INSERT INTO t VALUES (2)"); // not tagged with any block
  throw new Error("should have been refused");
} catch (e) {
  console.log("refused:", String(e).slice(0, 72));
}
await tx.execute("INSERT INTO t VALUES (3)"); // statements of the block are fine
await tx.commit(); // explicit close

// idle again: autocommit works
await db.execute("INSERT INTO t VALUES (4)");
console.log(await db.queryOne("SELECT group_concat(id) AS ids FROM t"));
db.close();
// refused: TypeError: a transaction is active: autocommit statements are not allo…
// { ids: '1,3,4' }
```

Rules 1 and 2 in full: Demos 8 and 9 below. `tests/deferred_tx.mjs` is the test gate for these rules — 6 of its 8 cases fail against the pre-fix implementation (measured 6/8 FAIL), and would fail again if the fix were reverted.

## API

### Database

| Method                         | Returns                      | Notes                                                                                                                                       |
| ------------------------------ | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `new Database(path, options?)` | —                            | `path` is `":memory:"` or a file path                                                                                                       |
| `execute(sql, ...bindings)`    | `Promise<Changes>`           | one statement, returns `{ changes, lastInsertRowid }`                                                                                        |
| `queryOne(sql, ...bindings)`   | `Promise<Row \| null>`       | first row, or `null`                                                                                                                         |
| `query(sql, ...bindings)`      | `AsyncIterableIterator<Row>` | lazy cursor, pulled 64 rows per batch                                                                                                       |
| `begin(kind?)`                 | `Promise<Transaction>`       | resolves with the handle; a busy connection yields a **queued** block. `kind`: `"deferred"` (default) / `"immediate"` / `"exclusive"` |
| `serialize(name?)`             | `Promise<Uint8Array>`        | whole-database snapshot (default `main`)                                                                                                    |
| `Database.deserialize(buf)`    | `Database`                   | snapshot → a new **in-memory** database; takes no options                                                                                   |
| `loadExtension(path)`          | `Promise<void>`              | load an extension                                                                                                                           |
| `fileControl(cmd, value?)`     | `Promise<void>`              | integer-only wrapper over `sqlite3_file_control`                                                                                            |
| `close(throwOnError?)`         | `void`                       | stops the worker and closes the connection; queued statements are rejected with `database is closed`                                        |

`execute`, `queryOne` and `query` are autocommit statements: while a transaction holds the connection they throw (rule 1); on an idle connection they resolve after the statement ran.

`options`: `readonly` / `readwrite` / `create` (default `READ_WRITE|CREATE`), `safeIntegers` (INTEGER columns and `lastInsertRowid` read back as `BigInt`), `strict` (the binding count must equal the placeholder count, otherwise a `RangeError` is thrown at the call site).

### Transaction / Savepoint

`Transaction` has the same methods as `Database` (`execute` / `query` / `queryOne`); what changes with the block's state is described in rule 3 above. The methods themselves:

| Method                          | Returns                      | Notes                                                                        |
| ------------------------------- | ---------------------------- | ---------------------------------------------------------------------------- |
| `tx.execute` / `tx.queryOne`    | `Promise<...>`               | run one statement inside the block                                           |
| `tx.query`                      | `AsyncIterableIterator<Row>` | async cursor over the block, same 64-row batches as `db.query`               |
| `tx.savepoint()`                | `Promise<Savepoint>`         | issues `SAVEPOINT sp<N>`: a partial-rollback point in the block |
| `sv.rollback()`                 | `Promise<void>`              | `ROLLBACK TO`: undoes only what came after the savepoint                      |
| `sv.release()`                  | `Promise<void>`              | `RELEASE`; implicit at commit                                                |
| `tx.commit()` / `tx.rollback()` | `Promise<void>`              | closes the block; every later call on the handle throws `transaction is closed` |

### Type mapping

| JS           | SQLite           | Read back as                                                                                                    |
| ------------ | ---------------- | --------------------------------------------------------------------------------------------------------------- |
| `string`     | TEXT             | `string`                                                                                                        |
| `number`     | INTEGER / REAL   | `number`                                                                                                        |
| `bigint`     | INTEGER (64-bit) | not accepted as input yet (see Known limitations); read back as `number`, or `bigint` with `safeIntegers: true` |
| `boolean`    | INTEGER (1/0)    | `number`                                                                                                        |
| `Uint8Array` | BLOB             | `Uint8Array`                                                                                                    |
| `null`       | NULL             | `null`                                                                                                          |

## Other semantics

1. **One statement per call**: `execute` / `query` / `queryOne` reject a multi-statement string with `Multiple statements provided`. Apply schema scripts one statement at a time.
2. **PRAGMAs return a row**: use `queryOne("PRAGMA ...")`, not `execute`.
3. **Two kinds of errors**: SQLite errors carry a result-code prefix such as `code=19; UNIQUE constraint failed: t.id`, where `SQLITE_RANGE/CONSTRAINT/READONLY/MISUSE` map to `RangeError` and everything else to `TypeError`. The module's own rule errors carry **no** `code=` prefix — a refused autocommit, `transaction is closed`, `worker closed` are all `TypeError`; only the `strict` binding count (`expected N bound parameter(s), got M`) is a `RangeError`.
4. **Throw vs reject**: nothing this module does throws on the JS thread. Every method either returns a Promise that rejects or a lazy cursor whose first iteration rejects — `db.query("NOT SQL")` fails inside the `for await`, not at the call. The one exception is argument validation done before any worker work (`sql`/`path` type checks, and the `strict` binding count), which still throws at the call site.
5. **Cursors may overlap and be abandoned**: one connection can hold several undrained `query()` cursors at once and interleave them; `break`ing or dropping the iterator tells the worker to release it, without affecting later queries.

## Demos

### 0. Open a database, set PRAGMAs

A file database already opens in WAL mode with a 5 s busy timeout; here we just read that back. PRAGMAs return a row, so use `queryOne`:

```js
#!/usr/bin/env aike -m
import { Database } from "sqlite";

const db = new Database(":memory:"); // file: new Database("app.db", { create: true })
console.log(await db.queryOne("PRAGMA journal_mode")); // { journal_mode: 'memory' }, 'wal' for a file
await db.queryOne("PRAGMA foreign_keys = ON");
```

### 1. Write a row: `execute`

`execute` runs one statement; the `changes` and `lastInsertRowid` it returns come from that run:

```js
await db.execute(`CREATE TABLE notes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  title TEXT NOT NULL,
  body  TEXT,
  score REAL,
  data  BLOB
)`);
const r = await db.execute(
  "INSERT INTO notes (title, body, score, data) VALUES (?, ?, ?, ?)",
  "hello",
  "aike-sqlite",
  4.5,
  new Uint8Array([1, 2, 3]),
);
console.log(r); // { changes: 1, lastInsertRowid: 1 }
```

### 2. Read a row: `queryOne`

Returns one row object, or `null` when nothing matches. BLOBs go in and come out as `Uint8Array`:

```js
console.log(await db.queryOne("SELECT * FROM notes WHERE id = 1"));
// { id: 1, title: 'hello', body: 'aike-sqlite', score: 4.5, data: Uint8Array([1, 2, 3]) }

console.log(await db.queryOne("SELECT * FROM notes WHERE id = 999")); // null
```

### 3. Read many rows: the `query` cursor

`query` returns an async cursor, consumed row by row with `for await`. Several cursors can stay open on one connection without cancelling each other; a `break` abandons one and the worker releases it:

```js
for await (const row of db.query("SELECT id, title FROM notes ORDER BY id")) {
  console.log("outer:", row.id, row.title);
  for await (const same of db.query(
    "SELECT body FROM notes WHERE id = ?",
    row.id,
  )) {
    console.log("  inner:", same.body); // the outer cursor is still open
  }
  break; // abandon the outer cursor early
}
```

### 4. 64-bit integers: `safeIntegers`

INTEGER columns read back as `number` by default; `safeIntegers` turns them — and `lastInsertRowid` — into `BigInt`:

```js
const bigDb = new Database(":memory:", { safeIntegers: true });
await bigDb.execute("CREATE TABLE big (n INTEGER)");
await bigDb.execute("INSERT INTO big VALUES (?)", 9007199254740992); // 2^53, exact as a number
const big = await bigDb.queryOne("SELECT n FROM big");
console.log(String(big.n), typeof big.n); // 9007199254740992 bigint
const bigIns = await bigDb.execute("INSERT INTO big VALUES (7)");
console.log(bigIns.changes, String(bigIns.lastInsertRowid)); // 1 2 — safeIntegers covers lastInsertRowid too
bigDb.close();
```

### 5. One atomic unit: `begin` / `commit` / `rollback`

Reach for `begin()` only when several statements must succeed or fail together. Inside the block you read your own writes; `rollback` erases them:

```js
const tx = await db.begin("immediate"); // or "deferred" / "exclusive"
await tx.execute("INSERT INTO notes (title) VALUES (?)", "in-tx");
console.log(
  await tx.queryOne("SELECT count(*) AS n FROM notes WHERE title = 'in-tx'"),
); // { n: 1 }
await tx.rollback();
console.log(
  await db.queryOne("SELECT count(*) AS n FROM notes WHERE title = 'in-tx'"),
); // { n: 0 }
```

### 6. Undo only the second half: savepoint

A savepoint is a marker inside the block, not a nested transaction; `rollback()` goes back to the marker and keeps everything before it:

```js
const spTx = await db.begin();
await spTx.execute("INSERT INTO notes (title) VALUES (?)", "kept");
const sp = await spTx.savepoint(); // issues SAVEPOINT sp<N>
await spTx.execute("INSERT INTO notes (title) VALUES (?)", "discarded");
await sp.rollback(); // ROLLBACK TO: everything after the marker is undone
await spTx.commit();
console.log(
  await db.queryOne(
    "SELECT group_concat(title) AS titles FROM notes WHERE title IN ('kept','discarded')",
  ),
); // { titles: 'kept' }
```

### 7. Fail as a whole: multi-statement writes

If any statement in the block fails, everything already executed in it is undone — this is the one reason to use a declared transaction:

```js
const good = await db.begin("immediate");
await good.execute("INSERT INTO notes (title) VALUES (?)", "a");
await good.execute("INSERT INTO notes (title) VALUES (?)", "b");
await good.commit(); // both take effect

const bad = await db.begin("immediate");
await bad.execute("INSERT INTO notes (title) VALUES (?)", "c");
try {
  await bad.execute("INSERT INTO notes (id, title) VALUES (1, 'dup')"); // id 1 already exists
} catch (e) {
  console.log("error in block:", String(e)); // RangeError: code=19; UNIQUE constraint failed: notes.id
}
await bad.rollback(); // the whole block is discarded, c never lands
console.log(
  await db.queryOne("SELECT group_concat(title) AS titles FROM notes"),
);
// { titles: 'hello,kept,a,b' } — c is not there
```

### 8. Rule 1: no autocommit while a transaction holds the connection

A bare `db.execute` / `db.queryOne` / `db.query` throws while a transaction is active — no riding along, and no reading data that is not yours. Once the transaction ends, everything works again:

```js
const busy = await db.begin("immediate");
await busy.execute("INSERT INTO notes (title) VALUES (?)", "owned-by-busy");

try {
  await db.execute("INSERT INTO notes (title) VALUES (?)", "orphan");
} catch (e) {
  console.log(String(e)); // TypeError: a transaction is active: autocommit statements are not allowed; …
}
try {
  for await (const _ of db.query("SELECT id FROM notes")) {
  } // query is refused too, on first iteration
} catch (e) {
  console.log(String(e)); // same
}
await busy.rollback();

console.log(
  await db.execute("INSERT INTO notes (title) VALUES (?)", "after-rollback"),
);
// idle again: { changes: 1, lastInsertRowid: N }
```

### 9. Rule 2: a queued transaction returns only once it has run

On a busy connection `begin()` hands you a handle right away and the block joins the queue. Its statements neither run nor return until the previous transaction ends; you get the real result after the block is promoted and the statement executed:

```js
const first = await db.begin("immediate");
await first.execute(
  "INSERT INTO notes (title) VALUES (?)",
  "holds-the-connection",
);

const second = await db.begin(); // first is still running → second queues
second
  .execute("INSERT INTO notes (title) VALUES (?)", "deferred")
  .then((res) => console.log("queued statement returned now:", res));

await new Promise((done) => setTimeout(done, 50));
console.log("nothing after 50ms (first still holds the connection)");

await first.commit(); // second is promoted; the INSERT runs only now
await second.commit();
```

### 10. Full-text search: FTS5 with BM25

Creating the table, writing and searching are all plain SQL. `bm25()` returns a negative score where smaller means more relevant (title weight 2, body weight 1 here):

```js
await db.execute("CREATE VIRTUAL TABLE notes_fts USING fts5(title, body)");
await db.execute(
  "INSERT INTO notes_fts (rowid, title, body) SELECT id, title, body FROM notes",
);
for await (const hit of db.query(
  "SELECT rowid AS id, title, bm25(notes_fts, 2.0, 1.0) AS rank FROM notes_fts WHERE notes_fts MATCH ? ORDER BY rank",
  "hello",
)) {
  console.log(hit);
}
```

### 11. Vector search: sqlite-vec's `vec0`

sqlite-vec is already registered on every connection at load time, so tables, writes and KNN queries are ordinary SQL:

```js
await db.execute(
  "CREATE VIRTUAL TABLE items USING vec0(id INTEGER PRIMARY KEY, embedding float[3])",
);
for (const id of [1, 2, 3]) {
  // in real life this is an embedding model's output; deterministic vectors here
  await db.execute(
    "INSERT INTO items (id, embedding) VALUES (?, vec_f32(?))",
    id,
    new Float32Array([id, 1, 0]),
  );
}
for await (const nb of db.query(
  "SELECT id, distance FROM items WHERE embedding MATCH ? ORDER BY distance LIMIT 3",
  new Float32Array([1, 1, 0]),
)) {
  console.log(nb); // distance ascending: nearest neighbour first
}
```

### 12. Hybrid search: BM25 + vectors fused with RRF

Both candidate lists are ranked, then scored as `1/(60 + rank)`; ids found by both come out on top. Note that a vec0 KNN query needs `LIMIT` or `k = ?`, and a window function in the select list defeats `LIMIT` detection — hence `k = 10`:

```js
for await (const fused of db.query(
  `WITH bm25_hits AS (
     SELECT rowid AS id, ROW_NUMBER() OVER (ORDER BY bm25(notes_fts)) AS pos
     FROM notes_fts WHERE notes_fts MATCH ?
   ),
   vec_hits AS (
     SELECT id, ROW_NUMBER() OVER (ORDER BY distance) AS pos
     FROM items WHERE embedding MATCH ? AND k = 10
   ),
   all_hits AS (
     SELECT id, pos FROM bm25_hits
     UNION ALL
     SELECT id, pos FROM vec_hits
   )
   SELECT id, sum(1.0 / (60 + pos)) AS rrf
   FROM all_hits GROUP BY id ORDER BY rrf DESC LIMIT 10`,
  "hello",
  new Float32Array([1, 1, 0]),
)) {
  console.log(fused);
}
```

### 13. Snapshot: `serialize` / `deserialize`

Dump the whole database to bytes, then restore it as a new in-memory database (the source is untouched). A WAL-mode file image cannot be restored — see Known limitations:

```js
const bytes = await db.serialize();
const copy = Database.deserialize(bytes); // a new in-memory database
console.log(await copy.queryOne("SELECT count(*) AS n FROM notes")); // same as the source
copy.close();
```

### 14. Errors: result codes and throw times

SQLite errors carry a `code=N` prefix (19 = constraint violation) and map to `RangeError`; a lazy cursor prepares on its first iteration, so broken SQL fails inside the loop:

```js
try {
  await db.execute("INSERT INTO notes (id, title) VALUES (1, 'x')"); // id 1 already exists
} catch (e) {
  console.log(String(e)); // RangeError: code=19; UNIQUE constraint failed: notes.id
}
try {
  for await (const _ of db.query("NOT SQL")) {
  }
} catch (e) {
  console.log(String(e)); // TypeError: near "NOT": syntax error in NOT SQL at offset 0
}
db.close();
```

## Known limitations

- `execute` / `query` / `queryOne` take a single statement; multi-statement strings are rejected (see Other semantics, 1).
- Binding a `BigInt` throws `TypeError: binding #1 (BigInt) must be a SQLite value` (the read direction, `safeIntegers`, works). To store an integer beyond 2^53, pass a string and `CAST(? AS INTEGER)`.
- `strict` validates only the number of `?` placeholders against the binding count; named parameters (`$`, `:`, `@`) are not matched by name.
- Do not write `db.execute("BEGIN")` / `"COMMIT"` by hand to bypass `begin()`: the worker's `active_tx` cannot see it, so a later `await db.begin()` would issue `BEGIN` inside a transaction and fail. The bare `BEGIN` in `tests/deserialize.mjs` is only a bulk-insert speed-up on a private in-memory database.
- A `serialize` → `deserialize` round trip works for `:memory:` and DELETE-journal databases; the image of a **WAL-mode file database** fails with `code=14; unable to open database file`.
- `deserialize` creates an in-memory database only and takes no options (constructor defaults apply).
- After `close()`, every method throws `worker closed`.
- Do not `await` a queued block's statements before the block is promoted: that Promise can only settle when the previous transaction ends, and you are the one blocking on it — a self-deadlock. Either let another task close the previous transaction, or close it before starting the queued block.
