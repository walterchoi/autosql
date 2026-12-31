import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// MariaDB before 10.10 stores the current time for a null in a TIMESTAMP that isn't said to be NULL.
describe.each(Object.values(LIVE_DATABASES))("a missing time on $sqlDialect", config => {
    const table = "null_times", schema = config.schema ?? "dbo", at = "2026-01-02T03:04:05Z";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });
    const read = async (column: string) => ((await db.runQuery(`SELECT ${column} AS v FROM ${schema}.${table} ORDER BY id`)).results as any[]).map(row => row.v === null ? null : new Date(row.v).getUTCFullYear());
    const load = async (how: string, rows: any[]) => {
        const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
        await stream?.write(rows);
        const result = stream ? await stream.end() : await db.autoSQL(table, rows, undefined, ["id"]);
        expect(result.error).toBeUndefined();
    };

    test.each(["autoSQL", "stream"])("stays null in a new, an added and a changed column (%s)", async how => {
        await load(how, [{ id: 1, made: at, later: "2026-01-02" }, { id: 2, made: null, later: null }]);
        expect(await read("made")).toEqual([2026, null]);
        await load(how, [{ id: 1, made: at, added: at, later: at }, { id: 2, made: null, added: null, later: null }]);
        for (const column of ["made", "added", "later"]) expect(await read(column)).toEqual([2026, null]);
    });

    test.each(["autoSQL", "stream"])("a stored time stays when a later row doesn't send it (%s)", async how => {
        await load(how, [{ id: 1, made: "2020-01-02T03:04:05Z", n: 1 }]);
        await load(how, [{ id: 1, n: 2 }]);
        expect(await read("made")).toEqual([2020]);
    });
});
