import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("no schema in the config on $sqlDialect", ({ schema, ...config }) => {
    const table = "default_schema";
    let db: Database;
    beforeEach(async () => {
        db = Database.create({ ...config, ...(config.sqlDialect === "mysql" && { database: schema }), useWorkers: false });
        await db.runQuery(db.getDropTableQuery(table));
    });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test("later loads find the table, change it and update its rows", async () => {
        const first = await db.autoSQL(table, [{ id: 1, v: "a" }, { id: 2, v: "b" }], undefined, ["id"]);
        const second = await db.autoSQL(table, [{ id: 2, v: "B", extra: 1 }], undefined, ["id"]);
        async function* pages() { yield [{ id: 3, v: "c", extra: 2 }]; }
        const third = await db.autoSQLChunked(table, pages(), undefined, ["id"]);
        const stream = await db.openStream(table, undefined, ["id"]);
        await stream.write([{ id: 1, v: "A", extra: 3 }]);
        const fourth = await stream.end();
        expect([first, second, third, fourth].map(result => result.error)).toEqual([undefined, undefined, undefined, undefined]);
        expect((await db.preview(table, [{ id: 4, v: "d", extra: 1 }], undefined, ["id"])).tables[0].action).toBe("noop");
        const rows = (await db.runQuery(`SELECT id, v, extra FROM ${config.sqlDialect === "sqlserver" ? "dbo." : ""}${table} ORDER BY id`)).results as any[];
        expect(rows.map(row => [Number(row.id), row.v, Number(row.extra)])).toEqual([[1, "A", 3], [2, "B", 1], [3, "c", 2]]);
    });
});
