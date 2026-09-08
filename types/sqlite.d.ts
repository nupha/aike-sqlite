// Type declarations for the "sqlite" module
// import { Database } from "sqlite";

export interface DatabaseOptions {
  readonly?: boolean;
  create?: boolean;
  readwrite?: boolean;
  safeIntegers?: boolean;
  strict?: boolean;
}

export interface Changes {
  changes: number;
  lastInsertRowid: number | bigint;
}

export class Database {
  constructor(path: string, options?: DatabaseOptions);

  // Single-statement blocks (async)
  execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
  query<Row = Record<string, unknown>>(sql: string, ...bindings: unknown[]): AsyncIterableIterator<Row>;
  queryOne<Row = Record<string, unknown>>(sql: string, ...bindings: unknown[]): Promise<Row | null>;

  serialize(name?: string): Promise<Uint8Array>;
  static deserialize(buf: ArrayBufferLike, options?: DatabaseOptions): Promise<Database>;

  begin(kind?: "deferred" | "immediate" | "exclusive"): Transaction;

  loadExtension(path: string): void;
  fileControl(cmd: number, value: unknown): void;

  close(throwOnError?: boolean): void;
}

export class Transaction {
  // Statements tagged with this tx: execute while active, or buffer into its pending block
  execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
  query<Row = Record<string, unknown>>(sql: string, ...bindings: unknown[]): AsyncIterableIterator<Row>;
  queryOne<Row = Record<string, unknown>>(sql: string, ...bindings: unknown[]): Promise<Row | null>;

  // Partial-rollback marker in this block (SQL SAVEPOINT/ROLLBACK TO) - not a nested transaction
  savepoint(): Savepoint;

  commit(): Promise<void>;    // closes the tx; worker promotes the next pending block
  rollback(): Promise<void>;
}

export class Savepoint {
  rollback(): Promise<void>;    // ROLLBACK TO sp<N> - discard statements after the savepoint
  release(): Promise<void>;     // RELEASE sp<N>; implicit at commit
}
