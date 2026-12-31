import { AutoSQLStreamHandle } from "../src/db/autosql";
import { DegradationPolicy } from "../src/db/degradationPolicy";
import { MYSQL_STATEMENT_BYTES } from "../src/helpers/statementSplit";
import type { DatabaseConfig, QueryInput } from "../src/config/types";
import { MYSQL_CONFIG } from "../src/db/config/mysqlConfig";
import { PGSQL_CONFIG } from "../src/db/config/pgsqlConfig";

// How large pages and reject lists are cut into statements, without a database.

const OK = { start: new Date(), end: new Date(), duration: 0, success: true, affectedRows: 0, results: [] };

function fakeDb(sqlDialect: DatabaseConfig["sqlDialect"], maxRows: (values: number) => number = () => Infinity, run = jest.fn().mockResolvedValue(OK)) {
    const config = { sqlDialect, streamingStagingPrefix: "autosql_stream__", rejectedRowsTable: "rejects", insertType: "UPDATE" as const };
    return {
        runWithSchema: (_s: unknown, fn: () => unknown) => fn(),
        runWithSignal: (_s: unknown, fn: () => unknown) => fn(),
        getConfig: () => config,
        getDialectConfig: () => (sqlDialect === "mysql" ? MYSQL_CONFIG : PGSQL_CONFIG),
        getMaxRowsPerInsert: maxRows,
        takesArrays: () => Promise.resolve(false),
        runTransaction: run,
        runQuery: jest.fn().mockResolvedValue(OK),
        warn: jest.fn(), log: jest.fn(), error: jest.fn(),
    };
}

// The text a driver that fills values in on the client would send, roughly.
const sentBytes = (query: QueryInput) => {
    const { query: text, params = [] } = query as { query: string; params?: unknown[] };
    return text.length + params.reduce<number>((sum, p) => sum + Buffer.byteLength(p === null ? "NULL" : `'${String(p)}'`) + 1, 0);
};

describe("a MySQL page counts everything bound on each row", () => {
    const write = async (rows: Record<string, unknown>[], cursor?: string) => {
        const db = fakeDb("mysql");
        const stream = new AutoSQLStreamHandle({ fetchTableMetadata: jest.fn() } as never, db as never, "t", "autosql_stream__t", "s", ["id"], { resumable: true, adoptedColumns: null });
        await stream.write(rows, cursor === undefined ? undefined : { cursor });
        return (db.runTransaction.mock.calls as QueryInput[][][])
            .map(call => call[0])
            .find(queries => /^INSERT INTO/.test((queries[0] as { query: string }).query))!;
    };

    test("a long cursor", async () => {
        const inserts = await write(Array.from({ length: 4_000 }, (_, i) => ({ id: i })), "c".repeat(2_000));
        for (const insert of inserts) expect(sentBytes(insert)).toBeLessThan(MYSQL_STATEMENT_BYTES * 2);
        expect(inserts.length).toBeGreaterThan(1);
    });

    test("the list of null columns", async () => {
        const nulls = Object.fromEntries(Array.from({ length: 60 }, (_, c) => [`a_long_column_name_${c}`, null]));
        const inserts = await write(Array.from({ length: 4_000 }, (_, i) => ({ id: i, ...nulls })));
        for (const insert of inserts) expect(sentBytes(insert)).toBeLessThan(MYSQL_STATEMENT_BYTES * 2);
    });

});

describe("rejected rows", () => {
    const failures = (n: number, data = "x") => Array.from({ length: n }, (_, i) => ({ row: { id: i, data }, error: "e" }));
    const queries = (db: ReturnType<typeof fakeDb>, list: ReturnType<typeof failures>) =>
        (new DegradationPolicy({} as never, db as never) as unknown as { rejectedRowsQueries(t: string, f: unknown): { params: unknown[] }[] })
            .rejectedRowsQueries("t", list);

    test("Postgres takes 16,383 of them in a statement", () => {
        const db = fakeDb("pgsql", values => Math.floor(65_535 / values));
        expect(queries(db, failures(20_000)).map(q => q.params.length / 4)).toEqual([16_383, 3_617]);
    });

    test("SQL Server takes 524, its parameter limit", () => {
        const db = fakeDb("sqlserver", values => Math.floor(2_098 / values));
        expect(queries(db, failures(1_200)).map(q => q.params.length / 4)).toEqual([524, 524, 152]);
    });

    test("MySQL is cut by size", () => {
        const parts = queries(fakeDb("mysql"), failures(3_000, "x".repeat(1_000)));
        expect(parts.length).toBeGreaterThan(2);
        expect(parts.reduce((sum, q) => sum + q.params.length / 4, 0)).toBe(3_000);
    });

    test("all parts after a failed staged merge are written in one transaction", async () => {
        const run = jest.fn().mockImplementation((statements: QueryInput[]) =>
            Promise.resolve(statements.length === 1 && /merge-one-row/.test((statements[0] as { query: string }).query) ? { ...OK, success: false, error: "bad" } : OK));
        const db = fakeDb("sqlserver", values => Math.floor(2_098 / values), run);
        const policy = new DegradationPolicy({ throwIfFinal: jest.fn() } as never, db as never) as unknown as {
            throwIfFinal: () => void;
            rejectedRowsQueries(t: string, f: unknown): QueryInput[];
        };
        jest.spyOn(require("../src/helpers/mergeGroup"), "buildMergeGroup").mockReturnValue([{ query: "merge-one-row", params: [] }]);
        policy.throwIfFinal = () => {};
        const data = failures(1_200).map(f => f.row);

        await (policy as unknown as { perPkAtomicStagingMerge(i: unknown): Promise<unknown> })
            .perPkAtomicStagingMerge({ table: "t", data, metaData: { id: { type: "int", primary: true } } }).catch(() => {});

        const rejects = (run.mock.calls as QueryInput[][][]).map(c => c[0]).filter(s => /INSERT INTO .*rejects/.test((s[0] as { query: string }).query));
        expect(rejects.map(s => s.length)).toEqual([3]);
        jest.restoreAllMocks();
    });
});
