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
}

export interface MssqlTransaction {
    begin(): Promise<unknown>;
    commit(): Promise<unknown>;
    rollback(): Promise<unknown>;
}

export interface MssqlTable {
    create: boolean;
    columns: { add(name: string, type: MssqlType, options: { nullable: boolean }): unknown };
    rows: { add(...values: (string | number | boolean | Date | null)[]): unknown };
}

export interface MssqlPool {
    config?: { pool?: { max?: number } };
    connect(): Promise<unknown>;
    close(): Promise<unknown>;
    request(): MssqlRequest;
}

export interface MssqlModule {
    ConnectionPool: new (config: object) => MssqlPool;
    Transaction: new (pool: MssqlPool) => MssqlTransaction;
    Request: new (parent: MssqlPool | MssqlTransaction) => MssqlRequest;
    Table: new (name: string) => MssqlTable;
    MAX: number;
    Int: MssqlType;
    BigInt: MssqlType;
    SmallInt: MssqlType;
    Float: MssqlType;
    Bit: MssqlType;
    Date: MssqlType;
    Time: MssqlType;
    DateTime2: MssqlType;
    Decimal(precision: number, scale: number): MssqlType;
    NVarChar(length: number): MssqlType;
}
