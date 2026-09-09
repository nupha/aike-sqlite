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

  execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
  query<Row = Record<string, unknown>>(
    sql: string,
    ...bindings: unknown[]
  ): AsyncIterableIterator<Row>;
  queryOne<Row = Record<string, unknown>>(
    sql: string,
    ...bindings: unknown[]
  ): Promise<Row | null>;

  serialize(name?: string): Promise<Uint8Array>;
  static deserialize(buf: ArrayBufferLike, options?: DatabaseOptions): Database;

  begin(kind?: "deferred" | "immediate" | "exclusive"): Transaction;

  loadExtension(path: string): Promise<void>;
  fileControl(cmd: number, value?: number): Promise<void>;

  close(throwOnError?: boolean): void;
}

export class Transaction {
  execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
  query<Row = Record<string, unknown>>(
    sql: string,
    ...bindings: unknown[]
  ): AsyncIterableIterator<Row>;
  queryOne<Row = Record<string, unknown>>(
    sql: string,
    ...bindings: unknown[]
  ): Promise<Row | null>;

  savepoint(): Savepoint;

  commit(): Promise<void>;
  rollback(): Promise<void>;
}

export class Savepoint {
  rollback(): Promise<void>;
  release(): Promise<void>;
}

export class QueryIterator {
  next(): Promise<{
    value: Record<string, unknown> | undefined;
    done: boolean;
  }>;
}
