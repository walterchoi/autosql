import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("one key several times in a load on $sqlDialect", config => {
    const table = "repeated_keys", schema = config.schema ?? "dbo";
    let db: Database;
    const open = async (extra: object = {}) => {
        db = Database.create({ ...config, useWorkers: false, ...extra });
        await drop();
    };
    const drop = async () => { for (const name of [table, `${table}__history`, `${table}_items`]) await db.runQuery(db.getDropTableQuery(name)); };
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

    test("times within one second are different keys", async () => {
        await open();
        const rows = ["2026-01-02T03:04:05.123Z", "2026-01-02T03:04:05.456Z"].map((at, i) => ({ at, id: i }));
        for (const [n, load] of [rows, rows, [...rows, { at: "2026-01-02T03:04:05.789Z", id: 2 }]].entries()) {
            const result = await db.autoSQL(table, load, undefined, ["at"], n === 1 ? { onDuplicateKey: "error" } : undefined);
            expect([result.error, (result.warnings ?? []).filter(text => text.includes("later row"))]).toEqual([undefined, []]);
            expect(await read()).toHaveLength(load.length);
        }
    });

    test.each([["whole", false], ["in chunks", true]])("a repeated parent row brings only its own nested items (%s)", async (_name, chunked) => {
        await open({ addNested: true, nestedTables: [`${table}_items`] });
        const rows = [{ id: 1, items: [{ sku: "a", note: "only on a" }, { sku: "b", note: "gone" }] }, { id: 2, items: [{ sku: "z", note: "kept" }] }, { id: 1, items: [{ sku: "c" }] }];
        async function* pages() { yield rows; }
        const result = chunked ? await db.autoSQLChunked(table, pages(), undefined, ["id"]) : await db.autoSQL(table, rows, undefined, ["id"]);
        expect(result.error).toBeUndefined();
        const items = (await db.runQuery(`SELECT * FROM ${schema}.${table}_items ORDER BY sku`)).results as any[];
        expect(items.map(item => [item.sku, item.note])).toEqual([["c", null], ["z", "kept"]]);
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
