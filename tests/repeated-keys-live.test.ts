import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("one key several times in a load on $sqlDialect", config => {
    const table = "repeated_keys", schema = config.schema ?? "dbo";
    let db: Database;
    const open = async (extra: object = {}) => {
        db = Database.create({ ...config, useWorkers: false, ...extra });
        await drop();
    };
    const drop = async () => { for (const name of [table, `${table}__history`]) await db.runQuery(db.getDropTableQuery(name)); };
    afterEach(async () => { await drop(); await db.closeConnection(); });
    const read = async (name = table) => (await db.runQuery(`SELECT * FROM ${schema}.${name} ORDER BY id`)).results as any[];

    test.each([["staging", {}], ["without staging", { useStagingInsert: false }], ["bulk", { bulkLoad: true }]])("the last row wins, with a warning (%s)", async (_name, extra) => {
        await open(extra);
        // "1" and 1 are one key once stored.
        const result = await db.autoSQL(table, [{ id: 1, v: "old" }, { id: 2, v: "x" }, { id: "1", v: "new" }], undefined, ["id"]);
        expect(result.error).toBeUndefined();
        expect((await read()).map(row => [Number(row.id), row.v])).toEqual([[1, "new"], [2, "x"]]);
        expect(result.warnings?.join()).toMatch(/1 row\(s\) for 'repeated_keys' have the same id/);
    });

    test("a field that the last row lacks keeps the value sent before it", async () => {
        await open();
        const result = await db.autoSQL(table, [{ id: 1, a: "first", b: "old" }, { id: 2, a: "x", b: "y" }, { id: 1, b: "new" }], undefined, ["id"]);
        expect(result.error).toBeUndefined();
        expect((await read())[0]).toMatchObject({ a: "first", b: "new" });
    });

    test("history keeps the stored version once", async () => {
        await open({ addHistory: true, historyTables: [table] });
        await db.autoSQL(table, [{ id: 1, v: 100 }], undefined, ["id"]);
        const result = await db.autoSQL(table, [{ id: 1, v: 101 }, { id: 1, v: 102 }], undefined, ["id"]);
        expect(result.error).toBeUndefined();
        expect((await read()).map(row => Number(row.v))).toEqual([102]);
        expect((await read(`${table}__history`)).map(row => Number(row.v))).toEqual([100]);
    });

    test("onDuplicateKey: 'error' still refuses the load", async () => {
        await open();
        const result = await db.autoSQL(table, [{ id: 1, v: 1 }, { id: 1, v: 2 }], undefined, ["id"], { onDuplicateKey: "error" });
        expect(result.errorCode).toBe("AUTOSQL_DUPLICATE_KEY");
    });

    test("a load without part of the key, and an unclear date, have their own codes", async () => {
        await open();
        await db.autoSQL(table, [{ id: 1, day: "2026-01-02", v: 1 }, { id: 1, day: "2026-01-03", v: 2 }], undefined, ["id", "day"]);
        expect((await db.autoSQL(table, [{ id: 1, v: 3 }])).errorCode).toBe("AUTOSQL_MISSING_KEY");
        expect((await db.autoSQL(table, [{ id: 1, day: "03/04/2026", v: 3 }])).errorCode).toBe("AUTOSQL_DATE_ORDER");
    });
});
