import { Database } from "../src/db/database";
import type { DataRow, DatabaseConfig, MetadataHeader, QueryInput } from "../src/config/types";
import { DB_CONFIG } from "./utils/testConfig";
import { SQLSERVER_TEST_CONFIG } from "./utils/allDialects";

// Staging batches are bound as arrays on Postgres (unnest) and SQL Server (OPENJSON). That must be
// indistinguishable from one placeholder per cell: same stored value, or same database error, for every
// column type, including types autosql never creates but an existing table may have.

const VALUES = [
    null, "0", "1", "-7", "128", "3000000000", "99999999999999999999", "1.5", "2.345", "-0.005", "1e-7", "1E+3", "1.23e10", " 5 ", "NaN", "Infinity",
    "true", "false", "t", "yes", "2026-01-15", "2026-01-15 10:20:30", "2026-01-15 10:20:30.123456", "2026-01-15T10:20:30+05:00", "2026-02-31", "10:20:30", "infinity",
    "a", "ab   ", "abcdef", "O'Brien \"q\" \\ back\\\\slash", "{a,b}", "NULL", "null ", "tab\tnl\ncr\r", "日本語 😀 é", "x".repeat(300), "y".repeat(5000),
    '{"a": [1, "2"], "b": "é\\n"}', "[1,2]", '"text"', "{1,2}", "3f2504e0-4f89-11d3-9a0c-0305e82c3301", "high", "\\x4142", "10.0.0.1/24",
];

const CASES: { config: DatabaseConfig; types: string[]; setup?: string[]; teardown?: string[] }[] = [
    {
        config: DB_CONFIG.pgsql,
        types: ["smallint", "int", "bigint", "numeric(9,2)", "numeric", "real", "double precision", "boolean", "date", "time", "timestamp", "timestamp(0)", "timestamptz",
            "char(3)", "varchar(3)", "varchar(400)", "text", "json", "jsonb", "uuid", "bytea", "inet", "interval", "test_schema.array_ins_level"],
        setup: ["DROP TYPE IF EXISTS test_schema.array_ins_level", "CREATE TYPE test_schema.array_ins_level AS ENUM ('low', 'high')"],
        teardown: ["DROP TYPE IF EXISTS test_schema.array_ins_level"],
    },
    {
        config: SQLSERVER_TEST_CONFIG,
        types: ["tinyint", "smallint", "int", "bigint", "decimal(9,2)", "float", "bit", "date", "time", "datetime2", "datetimeoffset", "nchar(3)", "nvarchar(3)", "varchar(400)",
            "nvarchar(400)", "nvarchar(max)", "uniqueidentifier", "money"],
    },
];

describe.each(CASES)("array-bound staging insert — $config.sqlDialect (live)", ({ config, types, setup, teardown }) => {
    const TABLE = "array_ins_eq";
    const ref = `test_schema.${TABLE}`;
    let db: Database;
    const exec = async (query: string) => { const r = await db.runQuery({ query, params: [] }); if (!r.success) throw new Error(`${r.error}: ${query}`); return r.results ?? []; };
    beforeAll(async () => {
        db = Database.create({ ...config, useWorkers: false });
        await db.establishConnection();
        await db.createSchema("test_schema");
        await db.runQuery(db.dropTableQuery(TABLE));
        for (const s of setup ?? []) await exec(s);
    });
    afterAll(async () => {
        await db.runQuery(db.dropTableQuery(TABLE));
        for (const s of teardown ?? []) await exec(s);
        await db.closeConnection();
    });

    const outcome = async (query: QueryInput) => {
        const r = await db.runQuery(query, 1); // one attempt: conversion errors would otherwise be retried with waits
        const rows = r.success ? await exec(`SELECT n, v FROM ${ref} ORDER BY n`) : [];
        if (r.success) await exec(`DELETE FROM ${ref}`);
        return r.success ? { rows, affected: r.affectedRows } : { error: r.error, code: r.errorCode };
    };

    test.each(types)("%s", async (type) => {
        await db.runQuery(db.dropTableQuery(TABLE));
        await exec(`CREATE TABLE ${ref} (n int, v ${type} NULL)`);
        const meta: MetadataHeader = { n: { type: "int" }, v: { type: "varchar" } };
        const build = await db.getArrayInsertBuilder(TABLE, ["n", "v"], 1000);
        if (!build) throw new Error("array insert unavailable");
        let stored = 0;
        const accepted: unknown[][] = [];
        for (const value of VALUES) {
            const rows = [["1", value]];
            const expected = await outcome(db.getInsertStatementQuery(TABLE, rows as unknown as DataRow[], meta, "INSERT"));
            const query = build(rows);
            if (!query) throw new Error("batch unexpectedly refused");
            expect({ value, ...await outcome(query) }).toEqual({ value, ...expected });
            if ("rows" in expected) { stored++; accepted.push([String(accepted.length), value]); }
        }
        expect(stored).toBeGreaterThan(1); // null plus at least one real value, or the comparison is vacuous
        // And all accepted values together, so columns and rows can't be transposed.
        const query = build(accepted);
        if (!query) throw new Error("batch unexpectedly refused");
        expect(await outcome(query)).toEqual(await outcome(db.getInsertStatementQuery(TABLE, accepted as unknown as DataRow[], meta, "INSERT")));
    });

    test("anything not provably equivalent is refused", async () => {
        await db.runQuery(db.dropTableQuery(TABLE));
        await exec(`CREATE TABLE ${ref} (n int, v ${config.sqlDialect === "pgsql" ? "text" : "nvarchar(max)"} NULL)`);
        const build = await db.getArrayInsertBuilder(TABLE, ["n", "v"], 1000);
        for (const cell of [5, true, undefined, new Date(0), "nul\0", "\ud800 lone"]) expect(build?.([["1", cell]])).toBeNull();
        expect(await db.getArrayInsertBuilder(TABLE, ["n", "v"], 1)).toBeNull();
        if (config.sqlDialect === "pgsql") {
            expect(await db.getArrayInsertBuilder(TABLE, ["n", "missing"], 1000)).toBeNull();
            await exec(`ALTER TABLE ${ref} ADD COLUMN arr int[]`);
            expect(await db.getArrayInsertBuilder(TABLE, ["n", "arr"], 1000)).toBeNull();
        }
    });

    test("a real load uses it, and stores the same rows as the VALUES path", async () => {
        const rows = Array.from({ length: 650 }, (_, i) => ({ id: i + 1, amount: i / 7, at: "2026-01-15T10:20:30Z", note: i % 9 ? `n'${i % 40}\\ é😀` : null, flag: i % 2 === 0 }));
        const load = async (table: string, allow: boolean) => {
            const sent: string[] = [];
            const target: any = db;
            const execute = target.executeQuery.bind(db);
            const spies = [jest.spyOn(target, "executeQuery").mockImplementation((q: any, c: any) => { sent.push(typeof q === "string" ? q : q.query); return execute(q, c); })];
            if (!allow) spies.push(jest.spyOn(target, "getArrayInsertBuilder").mockResolvedValue(null));
            await db.runQuery(db.dropTableQuery(table));
            const r = await db.autoSQL(table, rows, undefined, ["id"]);
            spies.forEach(s => { s.mockRestore(); });
            expect(r.error).toBeUndefined();
            const stored = await exec(`SELECT id, amount, at, note, flag FROM test_schema.${table} ORDER BY id`);
            await db.runQuery(db.dropTableQuery(table));
            return { stored, arrays: sent.filter(s => /unnest\(\$1|OPENJSON\(/.test(s)).length };
        };
        const fast = await load("array_ins_load", true), plain = await load("array_ins_load", false);
        expect(fast.arrays).toBe(7); // 650 rows in insertStack batches of 100
        expect(plain.arrays).toBe(0);
        expect(fast.stored).toEqual(plain.stored);
    });
});
