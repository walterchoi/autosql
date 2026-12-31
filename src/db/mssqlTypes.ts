/** `mssql` ships no types and is an optional peer, so the parts used are declared here.
 * Kept to what both supported majors (11 and 12) provide. */

/** `sql.Int`, or the result of a parameterised type such as `sql.NVarChar(50)`. */
export type MssqlType = object;

export interface MssqlResult {
    /** Absent when the batch returned no rows. */
    recordset?: Record<string, unknown>[];
    rowsAffected?: number[] | number;
}

export interface MssqlRequest {
    input(name: string, value: unknown): MssqlRequest;
    input(name: string, type: MssqlType, value: unknown): MssqlRequest;
    query(sql: string): Promise<MssqlResult>;
    batch(sql: string): Promise<MssqlResult>;
    bulk(table: MssqlTable): Promise<unknown>;
    cancel(): void;
    on(event: "done", listener: () => void): unknown;
    toReadableStream(options?: object): AsyncIterable<Record<string, unknown>>;
}

export interface MssqlTransaction {
    begin(): Promise<unknown>;
    commit(): Promise<unknown>;
    rollback(): Promise<unknown>;
}

export interface MssqlTable {
    create: boolean;
    columns: { add(name: string, type: MssqlType, options: { nullable: boolean }): unknown };
    rows: { add(...values: (string | null)[]): unknown };
}

export interface MssqlPool {
    config?: { pool?: { max?: number } };
    connect(): Promise<unknown>;
    close(): Promise<unknown>;
    request(): MssqlRequest;
    on(event: "error", listener: (error: unknown) => void): unknown;
}

export interface MssqlModule {
    ConnectionPool: new (config: object) => MssqlPool;
    Transaction: new (pool: MssqlPool) => MssqlTransaction;
    Request: new (parent: MssqlPool | MssqlTransaction) => MssqlRequest;
    Table: new (name: string) => MssqlTable;
    MAX: number;
    Int: MssqlType;
    NVarChar(length: number): MssqlType;
}
