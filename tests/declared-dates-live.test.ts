import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// A date that autosql can't read mustn't be left for the database to read by its own settings: Postgres takes 3/4/2026 for 4 March.
describe.each(Object.values(LIVE_DATABASES))("an unreadable date in a column declared as a date on $sqlDialect", config => {
    const table = "declared_dates";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test.each(["autoSQL", "autoSQL, one column declared", "stream"])("is refused in a new table too (%s)", async how => {
        for (const due of ["3/4/2026", "03/04/2026", "03/04/26", "03/04/2026 10:15"]) {
            const rows = [{ id: 1, due }], declared = { due: { type: "date", allowNull: true } } as any;
            const stream = how === "stream" ? await db.openStream(table, undefined, ["id"], { assumeSchema: declared }) : undefined;
            await stream?.write(rows);
            const assumeSchema = how === "autoSQL" ? { id: { type: "int", primary: true }, ...declared } : declared;
            const result = stream ? await stream.end() : await db.autoSQL(table, rows, undefined, ["id"], { assumeSchema });
            expect([due, result.errorCode]).toEqual([due, "AUTOSQL_DATE_ORDER"]);
        }
    });
});
