import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("a product code beside an unclear date on $sqlDialect", config => {
    const table = "date_lending", schema = config.schema ?? "dbo";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.createSchema(schema); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test.each(["autoSQL", "stream"])("doesn't decide how the date is read (%s)", async how => {
        const load = async (rows: any[]) => {
            const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
            await stream?.write(rows);
            return stream ? stream.end() : db.autoSQL(table, rows, undefined, ["id"]);
        };
        expect((await load([{ id: 1, code: "13-05-4410", due: "03/04/2026" }])).error).toBeUndefined();

        const [row] = (await db.runQuery(`SELECT due FROM ${schema}.${table}`)).results as { due: string }[];

        // Kept as typed: nothing says which part is the day.
        expect(row.due).toBe("03/04/2026");
    });
});

// The state has to survive the chunk loop itself.
describe.each(Object.values(LIVE_DATABASES))("in chunks on $sqlDialect", config => {
    const table = "date_lending_chunks", schema = config.schema ?? "dbo";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.createSchema(schema); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test("a code that stops being believable stops lending", async () => {
        async function* chunks() {
            yield [{ id: 1, code: "13-05-2020", due: "2026-01-01" }];
            yield [{ id: 2, code: "13-05-4410", due: "2026-01-02" }];
            yield [{ id: 3, code: "n/a", due: "03/04/2026" }];
        }

        const result = await db.autoSQLChunked(table, chunks(), undefined, ["id"]);

        expect(result.errorCode).toBe("AUTOSQL_DATE_ORDER");
    });

    // Only what chunk 1 left behind can lend here.
    test("a clear date in an earlier chunk still lends", async () => {
        async function* chunks() {
            yield [{ id: 1, made: "26/03/2026", due: "2026-01-01" }];
            yield [{ id: 2, made: "01/02/2026", due: "03/04/2026" }];
        }

        const result = await db.autoSQLChunked(table, chunks(), undefined, ["id"]);

        expect(result.error).toBeUndefined();
        const { results } = await db.runQuery(`SELECT COUNT(*) AS n FROM ${schema}.${table} WHERE due = '2026-04-03'`);
        expect(Number((results as { n: unknown }[])[0].n)).toBe(1);
    });
});
