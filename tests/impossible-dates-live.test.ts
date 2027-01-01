import type { DatabaseConfig } from "../src/config/types";
import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("dates that used to stop a load on $sqlDialect", config => {
    const table = "impossible_dates", rejects = "impossible_dates_rejects", schema = config.schema ?? "dbo";
    let db: Database;
    const open = (extra: Partial<DatabaseConfig> = {}) => Database.create({ ...config, useWorkers: false, ...extra });
    const clear = async () => { for (const name of [table, rejects]) await db.runQuery(db.getDropTableQuery(name)); };
    beforeEach(async () => { db = open(); await db.createSchema(schema); await clear(); });
    afterEach(async () => { await clear(); await db.closeConnection(); });

    const load = async (how: string, rows: any[], on = db) => {
        if (how !== "stream") return on.autoSQL(table, rows, undefined, ["id"]);
        const stream = await on.openStream(table, undefined, ["id"]);
        await stream.write(rows);
        return stream.end();
    };
    const day = (column: string) => config.sqlDialect === "mysql" ? `CAST(${column} AS CHAR)` : config.sqlDialect === "pgsql" ? `${column}::text` : `CONVERT(nvarchar(40), ${column}, 23)`;
    const stored = async (column: string) => (await db.runQuery(`SELECT ${day(column)} AS v FROM ${schema}.${table} ORDER BY id`)).results?.map(row => String(row.v).slice(0, 10));

    describe.each(["autoSQL", "stream"])("%s", how => {
        test.each(["31/4/2026", "31/04/2026"])("a new table keeps %s as it was sent", async value => {
            const rows = [{ id: 1, d: value }, { id: 2, d: "15/4/2026" }];
            expect((await load(how, rows)).error).toBeUndefined();
            expect((await load(how, rows)).error).toBeUndefined();
            expect(await stored("d")).toEqual([value, "15/4/2026"]);
        });

        test("a date column refuses it, and nothing is written", async () => {
            await load(how, [{ id: 1, d: "2026-01-20" }]);
            const result = await load(how, [{ id: 2, d: "31/4/2026" }, { id: 3, d: "15/4/2026" }]);
            expect(result).toMatchObject({ success: false, errorCode: "AUTOSQL_DATE_ORDER", dateColumns: ["d"] });
            expect(await stored("d")).toEqual(["2026-01-20"]);
        });

        test.each(["2026-04-01", "31/12/2999"])("a column with %s in it still settles another", async value => {
            await load(how, [{ id: 1, paid: "2026-01-20", due: "2026-01-21" }]);
            const result = await load(how, [{ id: 2, paid: "26/03/2026", due: "03/04/2026" }, { id: 3, paid: value, due: "05/04/2026" }]);
            expect(result.error).toBeUndefined();
            expect(await stored("due")).toEqual(["2026-01-21", "2026-04-03", "2026-04-05"]);
        });
    });

    test.each([["stream", true], ["autoSQL", false]])("with a table for rejected rows, only that row is set aside (%s, staging %s)", async (how, useStagingInsert) => {
        await load(how, [{ id: 1, d: "2026-01-20" }]);
        const other = open({ rejectedRowsTable: rejects, useStagingInsert });
        const result = await load(how, [{ id: 2, d: "31/4/2026" }, { id: 3, d: "15/4/2026" }], other);
        await other.closeConnection();
        expect(result.error).toBeUndefined();
        expect(await stored("d")).toEqual(["2026-01-20", "2026-04-15"]);
        expect(Number((await db.runQuery(`SELECT COUNT(*) AS n FROM ${schema}.${rejects}`)).results?.[0].n)).toBe(1);
    });
});
