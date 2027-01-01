import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// MySQL with explicit_defaults_for_timestamp off can't create a table with two required times: it gives the second a zero date and
// then refuses it. Needs such a server, which isn't the default: AUTOSQL_IMPLICIT_TIMES_PORT is its port.
const port = Number(process.env.AUTOSQL_IMPLICIT_TIMES_PORT);

(port ? describe : describe.skip)("MySQL with explicit_defaults_for_timestamp off", () => {
    const table = "implicit_times";
    const config = { ...LIVE_DATABASES.mysql, port }, schema = config.schema!;
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.createSchema(schema); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test.each(["autoSQL", "stream"])("creates a table with two required times, and a later missing one is null (%s)", async how => {
        const load = async (rows: any[]) => {
            const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
            await stream?.write(rows);
            const result = stream ? await stream.end() : await db.autoSQL(table, rows, undefined, ["id"]);
            expect(result.error).toBeUndefined();
        };
        await load([{ id: 1, made: "2020-01-02T03:04:05Z", sent: "2021-01-02T03:04:05Z", name: "a" }]);
        await load([{ id: 2, name: "b" }]);
        const rows = (await db.runQuery(`SELECT YEAR(made) AS made, YEAR(sent) AS sent FROM ${schema}.${table} ORDER BY id`)).results;
        expect(rows).toEqual([{ made: 2020, sent: 2021 }, { made: null, sent: null }]);
    });
});
