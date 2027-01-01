import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// A date autosql can't read, or whose order nothing shows, used to turn its date column into text, with no error.
describe.each(Object.values(LIVE_DATABASES))("a date column on $sqlDialect", config => {
    const table = "loose_dates", schema = config.schema ?? "dbo";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.createSchema(schema); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });
    const load = async (how: string, rows: any[]) => {
        const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
        await stream?.write(rows);
        return stream ? stream.end() : db.autoSQL(table, rows, undefined, ["id"]);
    };
    const type = async () => ((await db.runQuery(`SELECT data_type AS t FROM information_schema.columns WHERE table_schema = '${schema}' AND table_name = '${table}' AND column_name = 'due'`)).results as any[])[0].t;

    const cases = ["autoSQL", "stream"].flatMap(how => ["3/4/2026", "03/04/26", "3/4/26 10:15", "03/04/2026, 10:15:00 AM", "03/04/2026 10:15:00", "3.4.2026 9:05 pm", "26/03/2026 25:00"].map(value => [how, value]));
    test.each(cases)("refuses, not turns to text (%s, %s)", async (how, value) => {
        expect((await load(how, [{ id: 1, due: "2026-01-02" }])).error).toBeUndefined();
        const before = await type();

        const result = await load(how, [{ id: 2, due: value }]);

        expect(result.errorCode).toBe("AUTOSQL_DATE_ORDER");
        expect(await type()).toBe(before);
    });

    test.each(["autoSQL", "stream"])("takes one that can only be read one way (%s)", async how => {
        expect((await load(how, [{ id: 1, due: "2026-01-02" }])).error).toBeUndefined();
        const before = await type();
        expect((await load(how, [{ id: 2, due: "26/3/2026" }])).error).toBeUndefined();
        expect(await type()).toBe(before);
        expect((await load(how, [{ id: 3, due: "26-03-2026T10:15" }])).error).toBeUndefined();
        expect(await type()).toMatch(/date|time/i);
    });

    test("leaves such dates in a new column as text, and takes them in a text column", async () => {
        expect((await load("autoSQL", [{ id: 1, due: "3/4/2026" }])).error).toBeUndefined();
        expect((await load("autoSQL", [{ id: 2, due: "5/6/2026 10:00" }])).error).toBeUndefined();
        expect(await type()).toMatch(/char|text/i);
    });
});
