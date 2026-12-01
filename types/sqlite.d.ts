declare module "sqlite" {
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
    /**
     * Stream rows with `for await`. The cursor is lazy: nothing is prepared
     * until the first iteration, so the call returns at once and any SQL error
     * surfaces there rather than here.
     */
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

    /**
     * Start a transaction and resolve with its handle.
     *
     * Asynchronous: the connection's worker may be busy with an earlier
     * statement, and the wait happens on the runtime, never on the JS thread.
     * A second `begin()` on a connection that already has an active block
     * resolves right away with a **queued** block (see `Transaction`).
     */
    begin(kind?: "deferred" | "immediate" | "exclusive"): Promise<Transaction>;

    loadExtension(path: string): Promise<void>;
    fileControl(cmd: number, value?: number): Promise<void>;

    close(throwOnError?: boolean): void;
  }

  export class Transaction {
    execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
    /**
     * Stream rows with `for await`. The cursor is lazy: nothing is prepared
     * until the first iteration, so the call returns at once and any SQL error
     * surfaces there rather than here.
     */
    query<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): AsyncIterableIterator<Row>;
    queryOne<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): Promise<Row | null>;

    /**
     * Create a savepoint in this transaction.
     *
     * Asynchronous: if a statement of this transaction is still running, the
     * call waits for the worker without blocking the JS event loop.
     */
    savepoint(): Promise<Savepoint>;

    commit(): Promise<void>;
    rollback(): Promise<void>;
  }

  export class Savepoint {
    rollback(): Promise<void>;
    release(): Promise<void>;
  }
}
