import { Database } from "../src/db/database";
import type { ColumnDefinition } from "../src/config/types";
import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";

// bulkLoad must store what the default path stores, or fail where it fails. It used to store 12 for '12abc' on MySQL
// and, on SQL Server, NULL for every time and datetimes shifted by the host's zone (TZ is non-UTC in jest.config.js).
const VALUES: Record<string, unknown[]> = {
    int: ["5", 7, -1, "12abc", "1.5", "1e5", "0x10", "99999999999"],
    bigint: ["9007199254740993", "-9223372036854775808", 5],
    decimal: ["1.005", "12345678901234.5678", "99999999999.99", "0.12345", "abc"],
    double: ["1e-7", "0.1", "abc"],
    boolean: ["1", false, "true", "2", "abc"],
    date: ["2026-01-15", "2026-02-31", "nope"],
    time: ["10:20:30", "25:00:00"],
    datetime: ["2026-01-15 10:20:30", "2026-01-15T10:20:30Z", "2026-01-15 10:20:30.123", "nope"],
    datetimetz: ["2026-01-15T10:20:30+05:00", "2026-01-15T10:20:30Z"],
    varchar: ["ab", "abcdef", "é😀", "a\t\\n", "O'x"],
    text: ["x".repeat(5000), "null-ish", ""],
};
const SIZES: Record<string, Partial<ColumnDefinition>> = { decimal: { length: 18, decimal: 4 }, varchar: { length: 5 } };

describe.each(ALL_DIALECT_CONFIGS)("bulkLoad equals the default path ($sqlDialect, live)", (config) => {
    const TABLE = "bulk_equivalence";
    let dbs: Database[];
    beforeAll(async () => {
        dbs = [false, true].map(bulkLoad => Database.create({ ...config, schema: "test_schema", bulkLoad, useWorkers: false, addTimestamps: false }));
        for (const db of dbs) {
            await db.establishConnection();
            // Every rejection counts as permanent, or each one would wait through the retry delays.
            (db as any).getPermanentErrors = () => Promise.resolve({ includes: () => true });
        }
        await dbs[0].createSchema("test_schema");
    });
    afterAll(async () => {
        await dbs[0].runQuery(dbs[0].dropTableQuery(TABLE));
        for (const db of dbs) await db.closeConnection();
    });

    const load = async (db: Database, type: string, value: unknown) => {
        await db.runQuery(db.dropTableQuery(TABLE));
        const r = await db.autoSQL(TABLE, [{ id: 1, v: value }, { id: 2, v: null }], undefined, ["id"], {
            assumeSchema: { id: { type: "int", primary: true }, v: { type, allowNull: true, ...SIZES[type] } },
        });
        if (!r.success) return "rejected";
        const read = await db.runQuery({ query: `SELECT id, v FROM test_schema.${TABLE} ORDER BY id`, params: [] });
        return read.results;
    };

    test.each(Object.keys(VALUES))("%s", async (type) => {
        for (const value of VALUES[type]) {
            const [expected, actual] = [await load(dbs[0], type, value), await load(dbs[1], type, value)];
            expect({ value, stored: actual }).toEqual({ value, stored: expected });
        }
    });

    test("valid rows really go through the bulk path, with no fallback", async () => {
        const warn = jest.fn();
        const db = Database.create({ ...config, schema: "test_schema", bulkLoad: true, useWorkers: false, logger: { warn } });
        await db.establishConnection();
        await db.runQuery(db.dropTableQuery(TABLE));
        const rows = Array.from({ length: 50 }, (_, i) => ({ id: i + 1, n: i * 1.5, at: "2026-01-15 10:20:30", t: "10:20:30", s: `s${i % 7}` }));
        const r = await db.autoSQL(TABLE, rows, undefined, ["id"]);
        await db.closeConnection();
        expect(r.success).toBe(true);
        expect(warn.mock.calls.flat().filter(m => /bulkLoad failed/.test(String(m)))).toEqual([]);
    });
});
